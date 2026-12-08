import pytest

from mex.common.models import (
    AnyMergedModel,
    ItemsContainer,
    MergedActivity,
    MergedBibliographicResource,
    MergedPerson,
)
from mex.common.types import (
    AccessRestriction,
    MergedContactPointIdentifier,
    MergedOrganizationalUnitIdentifier,
    MergedPersonIdentifier,
)
from mex.extractors.invenio.transform import (
    get_unit_id_per_person,
    update_actor_references_where_needed,
)


@pytest.fixture
def merged_activity_contacts_with_contactpoint_fallback() -> MergedActivity:
    return MergedActivity(
        identifier="activityCPointFallback",
        contact=["thisIdIsBlocked"],
        externalAssociate=["thisIdIsBlocked", "thisIdentifierIsOkay"],
        involvedPerson=["thisIdentifierIsOkay"],
        responsibleUnit=["thisUnitIsResponsible"],
        title=["Activity with contact point Fallback"],
    )


@pytest.fixture
def merged_activity_contacts_with_unit_fallback() -> MergedActivity:
    return MergedActivity(
        identifier="activityUnitFallback",
        contact=["PersonWithFallbackUnit", "PersonWithoutFallback"],
        externalAssociate=[
            "thisIdIsBlocked",
            "thisIdentifierIsOkay",
            "PersonWithFallbackUnit",
        ],
        involvedPerson=["thisIdentifierIsOkay"],
        responsibleUnit=["thisUnitIsResponsible"],
        title=["Activity with Unit ID Fallback"],
    )


def test_get_unit_id_per_person(
    merged_ldap_person_list: list[MergedPerson],
    merged_unit_contactpoint_container: ItemsContainer[AnyMergedModel],
) -> None:
    assert get_unit_id_per_person(
        merged_ldap_person_list, merged_unit_contactpoint_container
    ) == {"PersonWithFallbackUnit": ["ValidUnitWithEmail"], "PersonWithoutFallback": []}


def test_update_actor_references_where_needed_with_contactpoint_fallback(
    merged_activity_contacts_with_contactpoint_fallback: MergedActivity,
) -> None:
    updated = update_actor_references_where_needed(
        merged_activity_contacts_with_contactpoint_fallback,
        [
            MergedPersonIdentifier("thisIdentifierIsOkay"),
            MergedPersonIdentifier("thisIdWouldBeOkayToo"),
        ],
        [MergedContactPointIdentifier("thisIsTheFallbackId")],
        {
            MergedPersonIdentifier("PersonWithFallbackUnit"): [
                MergedOrganizationalUnitIdentifier("ValidUnitWithEmail")
            ],
            MergedPersonIdentifier("PersonWithoutFallback"): [],
        },
    )
    assert updated.model_dump(exclude_defaults=True, mode="json") == {
        "identifier": "activityCPointFallback",
        # contact fallback applied to contact point
        "contact": ["thisIsTheFallbackId"],
        # externalAssociate is filtered to exclude invalid references
        "externalAssociate": ["thisIdIsBlocked", "thisIdentifierIsOkay"],
        # involvedPerson not updated because identifier not blocked
        "involvedPerson": ["thisIdentifierIsOkay"],
        # responsibleUnit not updated because not relating to persons
        "responsibleUnit": ["thisUnitIsResponsible"],
        "title": [{"value": "Activity with contact point Fallback", "language": "en"}],
    }


def test_update_actor_references_where_needed_with_unit_fallback(
    merged_activity_contacts_with_unit_fallback: MergedActivity,
) -> None:
    updated = update_actor_references_where_needed(
        merged_activity_contacts_with_unit_fallback,
        [
            MergedPersonIdentifier("thisIdentifierIsOkay"),
            MergedPersonIdentifier("thisIdWouldBeOkayToo"),
            MergedOrganizationalUnitIdentifier("ValidUnitWithEmail"),
            MergedOrganizationalUnitIdentifier("InvalidUnitNoEmail"),
        ],
        [MergedContactPointIdentifier("thisIsTheFallbackId")],
        {
            MergedPersonIdentifier("PersonWithFallbackUnit"): [
                MergedOrganizationalUnitIdentifier("ValidUnitWithEmail")
            ],
            MergedPersonIdentifier("PersonWithoutFallback"): [],
        },
    )
    assert updated.model_dump(exclude_defaults=True, mode="json") == {
        "identifier": "activityUnitFallback",
        # contact fallback applied to unit with email
        "contact": ["ValidUnitWithEmail"],
        # externalAssociate is just filtered, because no unit IDs allowed in that field
        "externalAssociate": [
            "thisIdIsBlocked",
            "thisIdentifierIsOkay",
            "PersonWithFallbackUnit",
        ],
        # involvedPerson not updated because identifier not blocked
        "involvedPerson": ["thisIdentifierIsOkay"],
        # responsibleUnit not updated because not relating to persons
        "responsibleUnit": ["thisUnitIsResponsible"],
        "title": [{"value": "Activity with Unit ID Fallback", "language": "en"}],
    }


def test_update_actor_references_where_needed_keeps_required_references() -> None:
    item = MergedBibliographicResource(
        identifier="bibResourceBlocked",
        accessRestriction=AccessRestriction["OPEN"],
        creator=["thisIdIsBlocked"],
        editor=["thisIdIsBlocked", "thisIdentifierIsOkay"],
        title=["Bibliographic resource with only blocked creators"],
    )
    updated = update_actor_references_where_needed(
        item,
        [MergedPersonIdentifier("thisIdentifierIsOkay")],
        [MergedContactPointIdentifier("thisIsTheFallbackId")],
        {},
    )
    assert updated is not item
    assert updated.model_dump(exclude_defaults=True, mode="json") == {
        "identifier": "bibResourceBlocked",
        "accessRestriction": "https://mex.rki.de/item/access-restriction-1",
        # required field without contact point range keeps its broken references
        "creator": ["thisIdIsBlocked"],
        # optional field is filtered to exclude invalid references
        "editor": ["thisIdentifierIsOkay"],
        "title": [
            {
                "value": "Bibliographic resource with only blocked creators",
                "language": "en",
            },
        ],
    }
    # the original item is left untouched
    assert item.editor == ["thisIdIsBlocked", "thisIdentifierIsOkay"]
