from typing import Any

from dagster import AssetExecutionContext, asset

from mex.common.cli import entrypoint
from mex.common.models import (
    ActivityMapping,
    ExtractedActivity,
)
from mex.common.types import MergedPersonIdentifier
from mex.extractors.assets import load_yaml
from mex.extractors.confluence_vvt.extract import (
    extract_confluence_vvt_merged_person_ids_by_query,
    fetch_all_vvt_pages_ids,
    get_all_persons_from_all_pages,
    get_all_units_from_all_pages,
    get_page_data_by_id,
)
from mex.extractors.confluence_vvt.models import ConfluenceVvtPage
from mex.extractors.confluence_vvt.transform import (
    transform_confluence_vvt_activities_to_extracted_activities,
)
from mex.extractors.filters import filter_by_global_rules
from mex.extractors.pipeline import run_job_in_process
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks import load


@asset(group_name="confluence_vvt")
def confluence_vvt_pages() -> list[ConfluenceVvtPage]:
    """Extract Confluence VVT sources."""
    page_ids = fetch_all_vvt_pages_ids()
    unfiltered_activities = get_page_data_by_id(page_ids)
    return filter_by_global_rules(
        get_extracted_primary_source_id_by_name("confluence-vvt"),
        unfiltered_activities,
    )


@asset(group_name="confluence_vvt")
def confluence_vvt_activity_mapping() -> dict[str, Any]:
    """Return activity mapping."""
    settings = ExtractorsSettings.get()
    return load_yaml(
        f"{settings.confluence_vvt.template_v1_mapping_path}/activity.yaml"
    )


@asset(group_name="confluence_vvt")
def confluence_vvt_merged_person_ids_by_query_str(
    confluence_vvt_pages: list[ConfluenceVvtPage],
    confluence_vvt_activity_mapping: dict[str, Any],
) -> dict[str, list[MergedPersonIdentifier]]:
    """Return mapping from query string to person IDs.

    Looks up and loads Confluence VVT persons along the way.
    """
    transformed_activity_mapping = ActivityMapping.model_validate(
        confluence_vvt_activity_mapping
    )
    contacts = get_all_persons_from_all_pages(
        confluence_vvt_pages, transformed_activity_mapping
    )
    involved_persons = get_all_units_from_all_pages(
        confluence_vvt_pages, transformed_activity_mapping
    )

    return extract_confluence_vvt_merged_person_ids_by_query(
        contacts + involved_persons
    )


@asset(group_name="confluence_vvt", metadata={"entity_type": "activity"})
def confluence_vvt_extracted_activities(
    context: AssetExecutionContext,
    confluence_vvt_pages: list[ConfluenceVvtPage],
    confluence_vvt_merged_person_ids_by_query_str: dict[
        str, list[MergedPersonIdentifier]
    ],
    confluence_vvt_activity_mapping: dict[str, Any],
) -> list[ExtractedActivity]:
    """Transform and load Confluence VVT activities."""
    mex_activities = transform_confluence_vvt_activities_to_extracted_activities(
        confluence_vvt_pages,
        ActivityMapping.model_validate(confluence_vvt_activity_mapping),
        confluence_vvt_merged_person_ids_by_query_str,
    )

    num_items = len(mex_activities)
    load(mex_activities)
    context.add_output_metadata({"num_items": num_items})
    return mex_activities


@entrypoint()
def run() -> None:  # pragma: no cover
    """Run the confluence-vvt extractor job in-process."""
    run_job_in_process("confluence_vvt")
