from collections import deque
from typing import cast

from dagster import asset

from mex.common.backend_api.connector import ReferenceFilter
from mex.common.cli import entrypoint
from mex.common.models import (
    MERGED_MODEL_CLASSES_BY_NAME,
    MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
    ItemsContainer,
    MergedConsent,
    MergedContactPoint,
    MergedPerson,
)
from mex.common.types import (
    MergedContactPointIdentifier,
    MergedOrganizationalUnitIdentifier,
    MergedPersonIdentifier,
)
from mex.extractors.invenio.extract import get_publishable_merged_items
from mex.extractors.invenio.filter import (
    filter_persons_with_approving_unique_consent,
)
from mex.extractors.invenio.models import InvenioItemsLike
from mex.extractors.invenio.transform import (
    get_unit_id_per_person,
    update_actor_references_where_needed,
)
from mex.extractors.pipeline import run_job_in_process
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks.ndjson import NdjsonSink
from mex.extractors.sinks.s3 import S3Sink


@asset(group_name="invenio")
def invenio_items_without_actors() -> InvenioItemsLike:
    """Get all items with entity types that are neither an actor nor skipped.

    Actor types are: Person, ContactPoint and OrganizationalUnit. These are fetched and
    handled specially at a later point.
    Settings:
        invenio.skip_entity_types: entity type to skip on top of actor types.
    """
    settings = ExtractorsSettings.get()
    allowed_entity_types = [
        entity_type
        for entity_type in MERGED_MODEL_CLASSES_BY_NAME
        if entity_type
        not in [
            *settings.invenio.skip_entity_types,
            "MergedPerson",
            "MergedContactPoint",
            "MergedOrganizationalUnit",
        ]
    ]
    merged_items = get_publishable_merged_items(entity_type=allowed_entity_types)
    return ItemsContainer(items=merged_items)


@asset(group_name="invenio")
def invenio_merged_ldap_persons() -> list[MergedPerson]:
    """Fetch all MergedPersons with Primary source = ldap."""
    return cast(
        "list[MergedPerson]",
        get_publishable_merged_items(
            entity_type=["MergedPerson"],
            reference_filters=[
                ReferenceFilter(
                    field="hadPrimarySource",
                    identifiers=[str(get_extracted_primary_source_id_by_name("ldap"))],
                )
            ],
        ),
    )


@asset(group_name="invenio")
def invenio_persons() -> InvenioItemsLike:
    """Get publishable persons with exactly 1 consent which is approving."""
    merged_persons = cast(
        "list[MergedPerson]",
        get_publishable_merged_items(entity_type=["MergedPerson"]),
    )
    merged_consent = cast(
        "list[MergedConsent]",
        get_publishable_merged_items(entity_type=["MergedConsent"]),
    )
    filtered_persons = filter_persons_with_approving_unique_consent(
        merged_persons, merged_consent
    )
    return ItemsContainer(items=filtered_persons)


@asset(group_name="invenio")
def invenio_contact_points_and_units() -> InvenioItemsLike:
    """Get publishable contact points and organizational units."""
    settings = ExtractorsSettings.get()
    allowed_entity_types = [
        entity_type
        for entity_type in ["MergedContactPoint", "MergedOrganizationalUnit"]
        if entity_type not in settings.invenio.skip_entity_types
    ]
    merged_items = get_publishable_merged_items(
        entity_type=allowed_entity_types,
    )
    return ItemsContainer(items=merged_items)


@asset(group_name="invenio")
def invenio_fallback_contact_identifiers() -> list[MergedContactPointIdentifier]:
    """Get the mex contact point as a fallback contact."""
    settings = ExtractorsSettings.get()
    merged_contact_points = cast(
        "list[MergedContactPoint]",
        get_publishable_merged_items(
            query_string=str(settings.contact_point.mex_email),
            entity_type=["MergedContactPoint"],
            reference_filters=[
                ReferenceFilter(
                    field="hadPrimarySource",
                    identifiers=[MEX_PRIMARY_SOURCE_STABLE_TARGET_ID],
                )
            ],
        ),
    )
    return [merged_contact_points[0].identifier]


@asset(group_name="invenio")
def invenio_fallback_unit_identifiers_by_person(
    invenio_merged_ldap_persons: list[MergedPerson],
    invenio_contact_points_and_units: InvenioItemsLike,
) -> dict[MergedPersonIdentifier, list[MergedOrganizationalUnitIdentifier]]:
    """For each Person get their unit IDs if the unit has an email address."""
    return get_unit_id_per_person(
        invenio_merged_ldap_persons,
        invenio_contact_points_and_units,
    )


@asset(group_name="invenio")
def invenio_items(
    invenio_items_without_actors: InvenioItemsLike,
    invenio_persons: InvenioItemsLike,
    invenio_contact_points_and_units: InvenioItemsLike,
    invenio_fallback_contact_identifiers: list[MergedContactPointIdentifier],
    invenio_fallback_unit_identifiers_by_person: dict[
        MergedPersonIdentifier, list[MergedOrganizationalUnitIdentifier]
    ],
) -> InvenioItemsLike:
    """All publishable items with updated person/contact references, where needed."""
    allowed_actors = {
        actor.identifier
        for actor in invenio_persons.items + invenio_contact_points_and_units.items
    }
    items_with_actors = [
        update_actor_references_where_needed(
            item,
            allowed_actors,
            invenio_fallback_contact_identifiers,
            invenio_fallback_unit_identifiers_by_person,
        )
        for item in invenio_items_without_actors.items
    ]
    return ItemsContainer(
        items=items_with_actors
        + invenio_persons.items
        + invenio_contact_points_and_units.items
    )


@asset(group_name="invenio")
def invenio_sink_load(invenio_items: InvenioItemsLike) -> None:
    """Write received merged items to the configured sink."""
    settings = ExtractorsSettings.get()
    sink: S3Sink | NdjsonSink
    if settings.invenio.sink == "s3":
        sink = S3Sink.get()
    else:
        sink = NdjsonSink.get()

    deque(sink.load(invenio_items.items), maxlen=0)


@entrypoint()
def run() -> None:  # pragma: no cover
    """Run the invenio job in-process to write the merged items ndjson."""
    run_job_in_process("invenio")
