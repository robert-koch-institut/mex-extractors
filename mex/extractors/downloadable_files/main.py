from collections import deque
from datetime import datetime
from typing import TYPE_CHECKING, cast
from zoneinfo import ZoneInfo

from dagster import asset

from mex.common.cli import entrypoint
from mex.extractors.downloadable_files.filter import (
    cluster_and_filter_bibliographic_resources_by_unit,
)
from mex.extractors.downloadable_files.models import (
    BibliographicResourceForCsv,
    CsvResource,
)
from mex.extractors.downloadable_files.transform import (
    create_csv_resource,
    create_datapackage_content,
    transform_merged_bibliographic_resources_for_csv,
)
from mex.extractors.invenio.extract import get_publishable_merged_items
from mex.extractors.pipeline import run_job_in_process
from mex.extractors.sinks.s3 import S3CsvSink

if TYPE_CHECKING:
    from mex.common.models import MergedBibliographicResource


@asset(group_name="downloadable_files")
def downloadable_files_publications_by_unit() -> dict[
    str, list[BibliographicResourceForCsv]
]:
    """Extract the bibliographic resources and transform to format for the csv list."""
    merged_bibliographic_resources = cast(
        "list[MergedBibliographicResource]",
        get_publishable_merged_items(entity_type=["MergedBibliographicResource"]),
    )
    merged_bibliographic_resources_by_unit = (
        cluster_and_filter_bibliographic_resources_by_unit(
            merged_bibliographic_resources
        )
    )
    return transform_merged_bibliographic_resources_for_csv(
        merged_bibliographic_resources_by_unit
    )


@asset(group_name="downloadable_files")
def downloadable_files_load(
    downloadable_files_publications_by_unit: dict[
        str, list[BibliographicResourceForCsv]
    ],
) -> None:
    """Write BibliographicResourceForCsv as CSV and datapackage.json to S3."""
    s3csv = S3CsvSink()
    resources: list[CsvResource] = []

    for (
        unit_name,
        publications,
    ) in downloadable_files_publications_by_unit.items():
        if not publications:
            continue

        publications_sorted_by_year = sorted(
            publications,
            key=lambda item: (
                item.publicationYear is not None,
                item.publicationYear or 0,
            ),
            reverse=True,
        )

        file_name_prefix = "Publikationen"
        csv_file_name = f"{file_name_prefix}_{unit_name.replace(' ', '')}.csv"
        deque(
            s3csv.load_for_unit(publications_sorted_by_year, file_name=csv_file_name),
            maxlen=0,
        )
        resources.append(
            create_csv_resource(
                file_name_prefix=file_name_prefix,
                unit_name=unit_name,
                csv_file_name=csv_file_name,
            )
        )

    datapackage_content = create_datapackage_content(
        resources,
        created=datetime.now(ZoneInfo("Europe/Berlin")).date(),
    )

    s3csv.load_datapackage(datapackage_content)


@entrypoint()
def run() -> None:  # pragma: no cover
    """Run the downloadable files job in-process to write publication CSVs."""
    run_job_in_process("downloadable_files")
