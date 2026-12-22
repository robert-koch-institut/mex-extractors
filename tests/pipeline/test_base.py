from typing import TYPE_CHECKING
from unittest.mock import MagicMock, patch

import pytest
from dagster import (
    AssetKey,
    DagsterInstance,
    DagsterRunStatus,
    RunRequest,
    RunsFilter,
    SkipReason,
    asset,
    build_sensor_context,
)
from dagster._core.test_utils import instance_for_test
from pytest import MonkeyPatch

from mex.extractors.pipeline.base import load_job_definitions
from mex.extractors.pipeline.checks.models.check import AssetCheck, AssetCheckRule

if TYPE_CHECKING:
    from mex.extractors.settings import ExtractorsSettings


def test_publishing_jobs_are_registered_via_sensor() -> None:
    defs = load_job_definitions()
    for job_name in ["invenio", "downloadable_files", "datenkompass"]:
        job = defs.resolve_job_def(job_name)
        assert job.tags["job_category"] == "publisher"


def test_load_job_definitions_raises_on_missing_asset_checks(
    monkeypatch: MonkeyPatch, settings: ExtractorsSettings
) -> None:
    monkeypatch.setattr(settings, "all_checks_path", "checks/does-not-exist")
    with pytest.raises(PermissionError):
        load_job_definitions()


def make_get_run_records(
    *,
    running: bool = False,
    extractor_end_time: float | None = None,
    end_time_by_job: dict[str, float] | None = None,
) -> MagicMock:
    """Fake `get_run_records` answering by the given `RunsFilter`."""
    end_time_by_job = end_time_by_job or {}

    def get_run_records(
        filters: RunsFilter, limit: int | None = None
    ) -> list[MagicMock]:
        if DagsterRunStatus.SUCCESS not in filters.statuses:
            return [MagicMock()] if running else []
        if filters.tags == {"job_category": "extractor"}:
            end_times = [] if extractor_end_time is None else [extractor_end_time]
        elif filters.job_name in end_time_by_job:
            end_times = [end_time_by_job[filters.job_name]]
        else:
            end_times = []
        return [MagicMock(end_time=end_time) for end_time in end_times][:limit]

    return MagicMock(side_effect=get_run_records)


def evaluate_monitor_sensor(get_run_records: MagicMock) -> object:
    with instance_for_test() as test_instance:
        test_instance.get_run_records = get_run_records  # type: ignore[method-assign]
        with patch.object(DagsterInstance, "get", return_value=test_instance):
            context = build_sensor_context(instance=test_instance)
            sensor = load_job_definitions().get_sensor_def("monitor_jobs_sensor")
            return sensor(context)


def test_monitor_skip_if_jobs_are_running() -> None:
    result = evaluate_monitor_sensor(
        make_get_run_records(running=True, extractor_end_time=1100)
    )

    assert isinstance(result, SkipReason)
    assert result.skip_message == (
        "No publishing because jobs are running at the moment."
    )


@pytest.mark.parametrize(
    ("extractor_end_time", "end_time_by_job", "expected_jobs"),
    [
        pytest.param(
            900,
            {"invenio": 1000, "downloadable_files": 1000, "datenkompass": 1000},
            set(),
            id="all-published",
        ),
        pytest.param(
            None,
            {},
            set(),
            id="no-extractor-run",
        ),
        pytest.param(
            1100,
            {"invenio": 1000, "downloadable_files": 1000, "datenkompass": 1000},
            {"invenio", "downloadable_files", "datenkompass"},
            id="all-unpublished",
        ),
        pytest.param(
            1100,
            {"invenio": 1000, "downloadable_files": 1000, "datenkompass": 1200},
            {"invenio", "downloadable_files"},
            id="datenkompass-run-manually",
        ),
        pytest.param(
            1100,
            {"invenio": 1200, "datenkompass": 1200},
            {"downloadable_files"},
            id="never-published",
        ),
    ],
)
def test_monitor_requests_unpublished_jobs(
    extractor_end_time: float | None,
    end_time_by_job: dict[str, float],
    expected_jobs: set[str],
) -> None:
    result = evaluate_monitor_sensor(
        make_get_run_records(
            extractor_end_time=extractor_end_time,
            end_time_by_job=end_time_by_job,
        )
    )

    if not expected_jobs:
        assert isinstance(result, SkipReason)
        assert result.skip_message == (
            "No complete unpublished run for any extractor job yet."
        )
    else:
        assert isinstance(result, list)
        assert all(isinstance(request, RunRequest) for request in result)
        assert {(r.job_name, r.run_key) for r in result} == {
            (job, f"{job}:{extractor_end_time}") for job in expected_jobs
        }


@pytest.mark.parametrize(
    (
        "group_name",
        "metadata",
        "return_value",
        "rules",
        "expected_check_created",
    ),
    [
        (
            "blueant",
            {"entity_type": "activity"},
            1,
            [{"fail_if": "x_items_more_than", "value": 5, "time_frame": "7d"}],
            1,
        ),
        (
            "blueant",
            {},
            2,
            [{"fail_if": "x_items_more_than", "value": 5, "time_frame": "7d"}],
            0,
        ),
        (
            "international_projects",
            {"entity_type": "activity"},
            3,
            [
                {"fail_if": "x_items_more_than", "value": 20, "time_frame": "7d"},
                {"fail_if": "x_items_less_than", "value": 5, "time_frame": "7d"},
            ],
            2,
        ),
        (
            "synopse",
            {"entity_type": "variable"},
            4,
            [
                {
                    "fail_if": "less_than_x_outbound",
                    "value": 1,
                    "time_frame": None,
                    "target_type": "VariableGroup",
                },
                {
                    "fail_if": "less_than_x_outbound",
                    "value": 1,
                    "time_frame": None,
                    "target_type": "Resource",
                },
            ],
            2,
        ),
    ],
    ids=[
        "one_check_created",
        "no_check_created",
        "two_checks_created",
        "duplicate_rule_names_with_target_type",
    ],
)
def test_asset_checks_created(  # noqa: PLR0913, PLR0917
    monkeypatch: MonkeyPatch,
    group_name: str,
    metadata: dict[str, str],
    return_value: int,
    rules: list[dict[str, str]],
    expected_check_created: int,
) -> None:
    @asset(key=AssetKey(["test_asset"]), group_name=group_name, metadata=metadata)
    def test_asset() -> int:
        return return_value

    monkeypatch.setattr(
        "mex.extractors.pipeline.base.load_assets_from_package_module",
        lambda module: [test_asset],
    )

    load_calls = []

    def load_mocked_asset_check(group_name: str, entity_name: str) -> AssetCheck:  # noqa: ARG001
        load_calls.append(entity_name)
        return AssetCheck(rules=[AssetCheckRule(**rule) for rule in rules])

    monkeypatch.setattr(
        "mex.extractors.pipeline.base.load_asset_check_from_settings",
        load_mocked_asset_check,
    )

    defs = load_job_definitions()

    assert len(list(defs.asset_checks or [])) == expected_check_created
