from dagster import AssetExecutionContext, asset

from mex.common.cli import entrypoint
from mex.common.models import (
    ExtractedActivity,
    ExtractedOrganization,
    ExtractedResource,
    ResourceMapping,
)
from mex.extractors.assets import load_yaml
from mex.extractors.biospecimen.extract import (
    extract_biospecimen_organizations,
    extract_biospecimen_resources,
)
from mex.extractors.biospecimen.models.source import BiospecimenResource
from mex.extractors.biospecimen.transform import (
    transform_biospecimen_resource_to_mex_resource,
)
from mex.extractors.pipeline import run_job_in_process
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks import load


@asset(group_name="biospecimen")
def biospecimen_resources() -> list[BiospecimenResource]:
    """Extract from biospecimen resources."""
    return extract_biospecimen_resources()


@asset(group_name="biospecimen", metadata={"entity_type": "resource"})
def biospecimen_extracted_resources(
    context: AssetExecutionContext,
    biospecimen_resources: list[BiospecimenResource],
    extracted_organization_rki: ExtractedOrganization,
    synopse_extracted_activities: list[ExtractedActivity],
) -> list[ExtractedResource]:
    """Transform biospecimen resources to extracted resources and load them to the sinks."""  # noqa: E501
    settings = ExtractorsSettings.get()
    resource_mapping = ResourceMapping.model_validate(
        load_yaml(f"{settings.biospecimen.mapping_path}/resource.yaml")
    )
    extracted_organizations = extract_biospecimen_organizations(biospecimen_resources)

    mex_sources = transform_biospecimen_resource_to_mex_resource(
        biospecimen_resources,
        extracted_organization_rki,
        synopse_extracted_activities,
        resource_mapping,
        extracted_organizations,
    )
    num_items = len(mex_sources)
    load(mex_sources)
    context.add_output_metadata({"num_items": num_items})
    return mex_sources


@entrypoint()
def run() -> None:  # pragma: no cover
    """Run the biospecimen extractor job in-process."""
    run_job_in_process("biospecimen")
