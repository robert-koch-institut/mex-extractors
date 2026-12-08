from collections import defaultdict
from typing import TYPE_CHECKING

from mex.common.exceptions import MExError
from mex.common.types import (
    AnyMergedIdentifier,
    MergedOrganizationalUnitIdentifier,
    Text,
)
from mex.extractors.downloadable_files.models import (
    BibliographicResourceForCsv,
    CsvDataPackage,
    CsvResource,
)
from mex.extractors.invenio.extract import get_publishable_merged_item
from mex.extractors.pipeline.publishing_helpers import GERMAN_PREFLABEL_BY_CONCEPT_ID

if TYPE_CHECKING:
    from datetime import date

    from mex.common.models import MergedBibliographicResource


def get_resolved_names(identifier: AnyMergedIdentifier, field: str) -> str:
    """Get names from referenced merged item ids.

    Args:
        identifier: identifier of referenced merged item of which to get the name.
        entity_type: entity type of the merged item.
        field: field of the merged item in which the name needs to be looked up.

    Returns:
        name as string or None if not found.

    Raises:
        MExError if name or merged item have the wrong type.
    """
    merged_item = get_publishable_merged_item(identifier)

    name_list = getattr(merged_item, field)

    if not name_list:
        return f"stableTargetId_{identifier}"

    name = name_list[0]

    if isinstance(name, Text):
        return name.value
    if isinstance(name, str):
        return name

    msg = "Looked up name is neither string nor text."
    raise MExError(msg)


def transform_merged_bibliographic_resources_for_csv(
    merged_bibliographic_resources_by_unit: dict[
        MergedOrganizationalUnitIdentifier, list[MergedBibliographicResource]
    ],
) -> dict[str, list[BibliographicResourceForCsv]]:
    """Transform merged bibliographic resources to bibliographic resources for csv.

    Args:
        merged_bibliographic_resources_by_unit: dictionary of merged bibliographic
            resources by department unit ids.

    Returns:
        dictionary of BibliographicResourceForCsv entries by department unit short names
    """
    bibliographic_resources_for_csv_by_unit: defaultdict[
        str, list[BibliographicResourceForCsv]
    ] = defaultdict(list)

    for (
        key_unit_id,
        merged_bibliographic_resources,
    ) in merged_bibliographic_resources_by_unit.items():
        key_unit_short_name = get_resolved_names(key_unit_id, "shortName")
        for bibliographic_resource in merged_bibliographic_resources:
            access_restriction = (
                GERMAN_PREFLABEL_BY_CONCEPT_ID.get(
                    bibliographic_resource.accessRestriction.value
                )
                if bibliographic_resource.accessRestriction
                else None
            )
            contributing_unit = [
                get_resolved_names(merged_unit_id, "shortName")
                for merged_unit_id in bibliographic_resource.contributingUnit
            ]
            creator = [
                get_resolved_names(merged_person_id, "fullName")
                for merged_person_id in bibliographic_resource.creator
            ]
            journal = [journal.value for journal in bibliographic_resource.journal]
            publisher = [
                get_resolved_names(merged_organization_id, "officialName")
                for merged_organization_id in bibliographic_resource.publisher
            ]
            publication_year = (
                str(bibliographic_resource.publicationYear)
                if bibliographic_resource.publicationYear is not None
                else None
            )
            title = [title.value for title in bibliographic_resource.title]

            bibliographic_resources_for_csv_by_unit[key_unit_short_name].append(
                BibliographicResourceForCsv(
                    accessRestriction=access_restriction,
                    contributingUnit=contributing_unit,
                    creator=creator,
                    doi=bibliographic_resource.doi,
                    journal=journal,
                    publicationYear=publication_year,
                    publisher=publisher,
                    title=title,
                )
            )

    return bibliographic_resources_for_csv_by_unit


def create_csv_resource(
    *,
    file_name_prefix: str,
    unit_name: str,
    csv_file_name: str,
) -> CsvResource:
    """Create a resource entry for a published CSV file.

    Args:
        file_name_prefix: The file name prefix.
        unit_name: The name of the department unit.
        csv_file_name: The name of the CSV file.

    Returns:
        a single CsvResource
    """
    return CsvResource(
        name=f"{file_name_prefix.lower()}-{unit_name.replace(' ', '').lower()}",
        title=f"{file_name_prefix} {unit_name}",
        path=csv_file_name,
    )


def create_datapackage_content(
    resources: list[CsvResource],
    *,
    created: date,
) -> bytes:
    """Create the datapackage.json content for published CSV reports.

    Args:
        resources: list of CsvResource
        created: Date the CSV was created.

    Returns:
        the content of the datapackage as bytes
    """
    datapackage = CsvDataPackage(
        created=created,
        resources=resources,
    )

    return datapackage.model_dump_json(
        indent=2,
        exclude_none=True,
    ).encode("utf-8")
