from functools import lru_cache
from typing import TYPE_CHECKING

from mex.common.models import ExtractedOrganization, OrganizationMapping
from mex.common.wikidata.extract import get_wikidata_location
from mex.common.wikidata.helpers import get_wikidata_organization_with_locations
from mex.common.wikidata.transform import (
    transform_wikidata_location_to_extracted_location,
)
from mex.extractors.assets import load_yaml
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks import load

if TYPE_CHECKING:
    from mex.common.types import MergedLocationIdentifier, MergedOrganizationIdentifier


def get_wikidata_organization_by_id(wikidata_id: str) -> ExtractedOrganization | None:
    """Get and load a wikidata item details by its ID.

    Args:
        wikidata_id: wikidata ID of organization

    Returns:
        extracted organization if found in wikidata
    """
    wikidata_organization_with_location = get_wikidata_organization_with_locations(
        wikidata_id.rsplit("/", maxsplit=1)[-1]
    )
    if wikidata_organization_with_location:
        load([wikidata_organization_with_location.primary_source])
        load(wikidata_organization_with_location.locations)
        load([wikidata_organization_with_location.organization])
        return wikidata_organization_with_location.organization
    return None


# TODO(ND): move this helper to mex-common
@lru_cache(maxsize=1)
def get_wikidata_organization_mapping() -> OrganizationMapping:
    """Load the organization mapping with already defined wikidata ids."""
    settings = ExtractorsSettings.get()
    return OrganizationMapping.model_validate(
        load_yaml(f"{settings.wikidata.mapping_path}/organization.yaml")
    )


def get_wikidata_organization_id_by_label(label: str) -> str | None:
    """Return an already defined wikidata id for the given label, if any."""
    organization_mapping = get_wikidata_organization_mapping()
    return next(
        iter(organization_mapping.identifierInPrimarySource.get_mapped_values(label)),
        None,
    )


@lru_cache(maxsize=1024)
def get_wikidata_extracted_organization_id_by_name(
    name: str,
) -> MergedOrganizationIdentifier | None:
    """Use helper function to look up an organization and return its stableTargetId.

    An organization searched by its Wikidata id on Wikidata and loaded into the
    configured sink. Also it's stable target id is returned.

    Returns:
        ExtractedOrganization stableTargetId if one matching organization is found.
        None if multiple matches / no match is found
    """
    if (wikidata_id := get_wikidata_organization_id_by_label(name)) and (
        extracted_organization := get_wikidata_organization_by_id(wikidata_id)
    ):
        return extracted_organization.stableTargetId
    return None


@lru_cache(maxsize=1024)
def get_wikidata_location_id_by_qid_or_url(
    qid_or_url: str,
) -> MergedLocationIdentifier | None:
    """Look up a location on wikidata, load it and return its stableTargetId.

    Args:
        qid_or_url: wikidata id (e.g. `Q183`) or complete wikidata entity url

    Returns:
        ExtractedLocation stableTargetId if a matching location is found.
        None if the id is malformed, unknown or the location has no label.
    """
    try:
        wikidata_location = get_wikidata_location(qid_or_url)
    except ValueError:
        return None
    if wikidata_location and (
        extracted_location := transform_wikidata_location_to_extracted_location(
            wikidata_location, get_extracted_primary_source_id_by_name("wikidata")
        )
    ):
        load([extracted_location])
        return extracted_location.stableTargetId
    return None
