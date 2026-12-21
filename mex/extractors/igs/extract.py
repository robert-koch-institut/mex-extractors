from collections import defaultdict
from typing import TYPE_CHECKING, cast

from mex.extractors.igs.connector import IGSConnector
from mex.extractors.igs.model import (
    IGSEnumSchema,
    IGSInfo,
    IGSPropertiesSchema,
    IGSSchema,
)
from mex.extractors.ldap.helpers import get_ldap_extracted_contact_point_by_mail

if TYPE_CHECKING:
    from mex.common.models import (
        AccessPlatformMapping,
        ExtractedContactPoint,
        ExtractedResource,
        ResourceMapping,
    )
    from mex.common.types import MergedResourceIdentifier


def extract_igs_info() -> IGSInfo:
    """Extract IGS info.

    Returns:
        IGS info
    """
    connector = IGSConnector.get()
    raw_json = connector.get_json_from_api()
    return IGSInfo(**raw_json.get("info", {}))


def extract_igs_schemas() -> dict[str, IGSSchema]:
    """Extract IGS schemas.

    Returns:
        IGS schemas by name
    """
    connector = IGSConnector.get()
    raw_json = connector.get_json_from_api()
    schemas = raw_json.get("components", {}).get("schemas", {})
    igs_schemas: dict[str, IGSSchema] = {}
    for key, value in schemas.items():
        if "enum" in value:
            igs_schemas[key] = IGSEnumSchema(**value)
        if "properties" in value:
            igs_schemas[key] = IGSPropertiesSchema(**value)
    return igs_schemas


def extract_endpoint_counts(
    igs_resource_mapping: ResourceMapping, igs_schemas: dict[str, IGSSchema]
) -> dict[str, str]:
    """Return IGS endpoint counts."""
    count_endpoints = [
        element.fieldInPrimarySource.split(" ")[0]
        for element in igs_resource_mapping.qualityInformation
        if element.fieldInPrimarySource
    ]
    if igs_resource_mapping.sizeOfDataBasis[0].fieldInPrimarySource:
        count_endpoints.append(
            igs_resource_mapping.sizeOfDataBasis[0].fieldInPrimarySource
        )
    connector = IGSConnector.get()
    pathogens = cast("IGSEnumSchema", igs_schemas["igsmodels__enums__Pathogen"]).enum
    endpoint_counts: dict[str, str] = {}
    for endpoint in count_endpoints:
        if endpoint == "/samples/count":
            for pathogen in pathogens:
                endpoint_counts[f"pathogen_{pathogen}"] = connector.get_endpoint_count(
                    endpoint=endpoint,
                    params={"pathogens": pathogen, "include_deleted": "false"},
                )
        else:
            endpoint_counts[endpoint] = connector.get_endpoint_count(endpoint=endpoint)
    return endpoint_counts


def extract_seq_repo_resource_ids_by_pathogen(
    seq_repo_resources: list[ExtractedResource], igs_schemas: dict[str, IGSSchema]
) -> dict[str, list[MergedResourceIdentifier]]:
    """Extract seq-repo resources if igs-id is represented in igs.

    Args:
        seq_repo_resources: seq repo resources
        igs_schemas: igs schemas by schema name

    Returns:
        seq repo resource id list by pathogen
    """
    pathogens = cast("IGSEnumSchema", igs_schemas["igsmodels__enums__Pathogen"]).enum
    pathogens_by_igs_id = {
        resource.identifierInPrimarySource: pathogen
        for resource in seq_repo_resources
        for pathogen in pathogens
        if pathogen in resource.identifierInPrimarySource
    }
    connector = IGSConnector.get()
    resource_ids_by_pathogen: defaultdict[str, list[MergedResourceIdentifier]] = (
        defaultdict(list)
    )

    for resource in seq_repo_resources:
        pathogen = pathogens_by_igs_id.get(resource.identifierInPrimarySource)
        if pathogen and connector.get_endpoint_count(
            endpoint="/samples/count",
            params={
                "pathogens": pathogen,
                "filter_str": f'.igs_id="{resource.identifierInPrimarySource}"',
                "include_deleted": "false",
            },
        ):
            resource_ids_by_pathogen[pathogen].append(resource.stableTargetId)

    return resource_ids_by_pathogen


def extract_igs_contact_points_by_mail(
    igs_resource_mapping: ResourceMapping,
    igs_access_platform_mapping: AccessPlatformMapping,
) -> dict[str, ExtractedContactPoint]:
    """Look up and load the contact points from the mapping default values by mail.

    Args:
        igs_resource_mapping: resources default value mapping model
        igs_access_platform_mapping: access platform default value mapping model

    Raises:
        EmptySearchResultError: If a mailbox is not found in LDAP
        FoundMoreThanOneError: If a mailbox is ambiguous in LDAP

    Returns:
        Extracted contact points by mail
    """
    mail_list = igs_resource_mapping.contact.get_mappable_values()
    if ac_contact := igs_access_platform_mapping.contact.get_mappable_values():
        mail_list.extend(ac_contact)

    return {
        mail: get_ldap_extracted_contact_point_by_mail(mail=mail) for mail in mail_list
    }
