from collections import defaultdict
from typing import TYPE_CHECKING, cast

from mex.common.exceptions import MExError
from mex.common.models import ActivityFilter
from mex.common.organigram.helpers import find_descendants
from mex.extractors.assets.helpers import load_yaml
from mex.extractors.invenio.extract import get_publishable_merged_items
from mex.extractors.organigram.helpers import get_unit_merged_id_by_synonym
from mex.extractors.settings import ExtractorsSettings

if TYPE_CHECKING:
    from mex.common.models import (
        MergedBibliographicResource,
        MergedOrganizationalUnit,
    )
    from mex.common.types import MergedOrganizationalUnitIdentifier


def _get_forbidden_units(
    settings: ExtractorsSettings,
) -> set[MergedOrganizationalUnitIdentifier]:
    all_activity_filter_mapping = ActivityFilter.model_validate(
        load_yaml(
            f"{settings.downloadable_files.mapping_path}/__all__/activity_filter.yaml"
        )
    )
    activity_filter_rule_by_field = {
        field.fieldInPrimarySource: field
        for field in all_activity_filter_mapping.fields
    }
    if activity_filter_rule_by_field["responsibleUnit"].filterRules[1].forValues:
        forbidden_unit_ids = {
            unit_id
            for unit_name in activity_filter_rule_by_field["responsibleUnit"]
            .filterRules[1]
            .forValues
            for unit_id in (get_unit_merged_id_by_synonym(unit_name.lower()) or [])
        }
    else:
        msg = "No units set for __all__/activity_filter.yaml"
        raise MExError(msg)

    return forbidden_unit_ids


def _cluster_publications_by_department(
    department_unit_id: MergedOrganizationalUnitIdentifier,
    merged_organizational_units: list[MergedOrganizationalUnit],
    forbidden_unit_ids: set[MergedOrganizationalUnitIdentifier],
    merged_bibliographic_resources: list[MergedBibliographicResource],
) -> list[MergedBibliographicResource]:
    descendant_unit_ids = set(
        find_descendants(
            merged_organizational_units,
            str(department_unit_id),
        )
    )
    descendant_unit_ids.add(str(department_unit_id))

    return [
        publication
        for publication in merged_bibliographic_resources
        if (
            any(
                str(unit_id) in descendant_unit_ids
                for unit_id in publication.contributingUnit
            )
            and not any(
                unit_id in forbidden_unit_ids
                for unit_id in publication.contributingUnit
            )
        )
    ]


def cluster_and_filter_bibliographic_resources_by_unit(
    merged_bibliographic_resources: list[MergedBibliographicResource],
) -> dict[MergedOrganizationalUnitIdentifier, list[MergedBibliographicResource]]:
    """Sort Bibliographic Resources by unit and filter out 'forbidden' units.

    This function gets all the unpublishable units from the __all__/activity_filter.
    Then it collects all units, which are departments (i.e. direct child units of PRAES)
    Then it sorts all Bibliographic Resources into a dict by department if the
    department or its child units contributed and if that contributing unit is not an
    unpublishable unit.

    Args:
        merged_bibliographic_resources: Merged Bibliographic Resources as list

    Returns:
        dictionary of Bibliographic Resources by allowed units
    """
    settings = ExtractorsSettings.get()

    forbidden_unit_ids = _get_forbidden_units(settings)

    merged_organizational_units = cast(
        "list[MergedOrganizationalUnit]",
        get_publishable_merged_items(entity_type=["MergedOrganizationalUnit"]),
    )

    bibliographic_resource_by_department: defaultdict[
        MergedOrganizationalUnitIdentifier, list[MergedBibliographicResource]
    ] = defaultdict(list)

    for (
        department_unit_name
    ) in settings.downloadable_files.departments_for_publications_csv:
        if (
            not (
                department_unit_ids := get_unit_merged_id_by_synonym(
                    department_unit_name
                )
            )
            or len(department_unit_ids) != 1
        ):
            msg = f"Error finding stableTargetId for department {department_unit_name}"
            raise MExError(msg)

        department_unit_id = department_unit_ids[0]

        bibliographic_resource_by_department[department_unit_id] = (
            _cluster_publications_by_department(
                department_unit_id,
                merged_organizational_units,
                forbidden_unit_ids,
                merged_bibliographic_resources,
            )
        )

    return bibliographic_resource_by_department
