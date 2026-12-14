from unittest.mock import MagicMock

import pytest

from mex.common.exceptions import MExError
from mex.common.models import (
    AnyMergedModel,
    MergedOrganizationalUnit,
    MergedPerson,
)
from mex.extractors.downloadable_files.main import downloadable_files_load
from mex.extractors.downloadable_files.models import (
    BibliographicResourceForCsv,
)
from mex.extractors.pipeline import load_job_definitions, run_job_in_process


@pytest.fixture
def mocked_get_publishable_merged_item(
    monkeypatch: pytest.MonkeyPatch,
    mocked_merged_organizational_units: list[MergedOrganizationalUnit],
) -> None:
    merged_items_by_identifier: dict[str, AnyMergedModel] = {
        str(unit.identifier): unit for unit in mocked_merged_organizational_units
    }
    merged_items_by_identifier["PersonIdentifier"] = MergedPerson(
        identifier="PersonIdentifier",
        fullName=["Dr. Test Person"],
    )

    def get_publishable_merged_item(identifier: object) -> AnyMergedModel:
        if item := merged_items_by_identifier.get(str(identifier)):
            return item

        msg = f"Unexpected identifier lookup: {identifier!r}"
        raise MExError(msg)

    monkeypatch.setattr(
        "mex.extractors.downloadable_files.transform.get_publishable_merged_item",
        get_publishable_merged_item,
    )


@pytest.mark.usefixtures(
    "mocked_backend_invenio",
    "mocked_get_publishable_merged_item",
    "mocked_s3sink_client",
    "mocked_wikidata",
)
def test_run_downloadable_files() -> None:
    assert run_job_in_process("downloadable_files")


def test_publishing_jobs_are_separate() -> None:
    defs = load_job_definitions()
    invenio_assets = {
        key.to_user_string()
        for key in defs.resolve_job_def("invenio").asset_layer.executable_asset_keys
    }
    downloadable_files_assets = {
        key.to_user_string()
        for key in defs.resolve_job_def(
            "downloadable_files"
        ).asset_layer.executable_asset_keys
    }
    assert "invenio_sink_load" in invenio_assets
    assert "downloadable_files_load" not in invenio_assets
    assert "downloadable_files_load" in downloadable_files_assets
    assert "invenio_sink_load" not in downloadable_files_assets


def test_downloadable_files_load_sorts_by_publication_year(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test sorting of Publications by Year (newest to oldest)."""
    older = BibliographicResourceForCsv(
        contributingUnit=["FG 1"],
        publicationYear="1999",
        creator=["A"],
        title=["Older"],
        journal=[],
        doi=None,
        accessRestriction="open",
        publisher=[],
    )
    newer = BibliographicResourceForCsv(
        contributingUnit=["FG 1"],
        publicationYear="2022",
        creator=["B"],
        title=["Newer"],
        journal=[],
        doi=None,
        accessRestriction="open",
        publisher=[],
    )

    sink = MagicMock()
    sink.load_for_unit.return_value = iter(())

    monkeypatch.setattr(
        "mex.extractors.downloadable_files.main.S3CsvSink",
        MagicMock(return_value=sink),
    )

    downloadable_files_load({"FG 1": [older, newer]})

    sink.load_for_unit.assert_called_once_with(
        [newer, older],
        file_name="Publikationen_FG1.csv",
    )
