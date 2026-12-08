from importlib import import_module
from typing import cast

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetKey,
    AssetsDefinition,
    AssetSelection,
    DagsterInstance,
    DagsterRunStatus,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    FilesystemIOManager,
    RunRequest,
    RunsFilter,
    ScheduleDefinition,
    SensorDefinition,
    SensorEvaluationContext,
    SkipReason,
    asset_check,
    define_asset_job,
    load_assets_from_package_module,
    sensor,
)

from mex.extractors.pipeline.checks.main import (
    check_item_count_rule,
    load_asset_check_from_settings,
)
from mex.extractors.settings import ExtractorsSettings


def run_job_in_process(group_name: str) -> bool:
    """Run the dagster job with the given group name locally in-process."""
    defs = load_job_definitions()
    job = defs.resolve_job_def(group_name)
    result = job.execute_in_process()
    return result.success


def build_monitor_jobs_sensor(publishing_group_names: list[str]) -> SensorDefinition:
    """Build a sensor that triggers the publishing jobs after extractors completed.

    One job is defined per publishing group. Dagster registers jobs targeted by a
    sensor automatically, so they need not be passed to `Definitions` separately.
    """
    publishing_jobs = [
        define_asset_job(
            group_name,
            AssetSelection.groups(group_name).upstream(),
            tags={"job_category": "publishers"},
        )
        for group_name in publishing_group_names
    ]

    @sensor(
        name="monitor_jobs_sensor",
        jobs=publishing_jobs,
        default_status=DefaultSensorStatus.RUNNING,
        minimum_interval_seconds=60 * 5,
    )
    def monitor_jobs_sensor(
        context: SensorEvaluationContext,  # noqa: ARG001
    ) -> list[RunRequest] | SkipReason:
        """Monitor the completion of all extractors and trigger the publishing jobs."""
        return evaluate_monitor_jobs(publishing_group_names)

    return monitor_jobs_sensor


def evaluate_monitor_jobs(
    publishing_group_names: list[str],
) -> list[RunRequest] | SkipReason:
    """Request runs for publishing jobs that have not run since the newest extractor."""
    instance = DagsterInstance.get()

    if instance.get_run_records(
        filters=RunsFilter(
            statuses=[
                DagsterRunStatus.STARTING,
                DagsterRunStatus.STARTED,
                DagsterRunStatus.CANCELING,
                DagsterRunStatus.QUEUED,
                DagsterRunStatus.NOT_STARTED,
            ],
        )
    ):
        return SkipReason("No publishing because jobs are running at the moment.")

    extractor_runs = instance.get_run_records(
        filters=RunsFilter(
            statuses=[DagsterRunStatus.SUCCESS],
            tags={"job_category": "extractor"},
        )
    )

    newest_extractor_run_ts = max(
        (
            run.end_time  # given in unix time notation
            for run in extractor_runs
            if run.end_time
        ),
        default=0.0,  # unix time notation for 1970
    )

    run_requests = []
    for group_name in publishing_group_names:
        newest_publishing_runs = instance.get_run_records(
            filters=RunsFilter(
                job_name=group_name,
                statuses=[DagsterRunStatus.SUCCESS],
            ),
            limit=1,
        )
        newest_publishing_run_ts = max(
            (run.end_time for run in newest_publishing_runs if run.end_time),
            default=0.0,
        )
        if newest_publishing_run_ts < newest_extractor_run_ts:
            run_requests.append(
                RunRequest(
                    job_name=group_name,
                    run_key=f"{group_name}:{newest_extractor_run_ts}",
                    run_config={},
                )
            )

    if not run_requests:
        return SkipReason("No complete unpublished run for any extractor job yet.")

    return run_requests


def create_asset_check(
    asset_key: AssetKey,
    group_name: str,
    entity_name: str,
    rule: str,
    target_type: str | None = None,
) -> AssetChecksDefinition:
    """Creating dynamical asset check for all rules."""
    target_suffix = f"_{target_type.lower()}" if target_type else ""
    check_name = (
        f"check_{asset_key.to_user_string()}_{rule.replace(' ', '_')}{target_suffix}"
    )

    @asset_check(asset=asset_key, blocking=True, name=check_name)
    def check(
        context: AssetCheckExecutionContext,
    ) -> AssetCheckResult:
        """Check that latest count fulfills rule."""
        passed = check_item_count_rule(
            context=context,
            asset_key=asset_key,
            extractor=group_name,
            entity_type=entity_name,
            rule_name=rule,
            target_type=target_type,
        )
        return AssetCheckResult(passed=passed, severity=AssetCheckSeverity.ERROR)

    return check


def load_job_definitions() -> Definitions:
    """Scan the given module for assets, define jobs and io and return definitions."""
    settings = ExtractorsSettings.get()

    resources = {"io_manager": FilesystemIOManager()}
    module = import_module("mex.extractors")
    assets = load_assets_from_package_module(module)

    checks: list[AssetChecksDefinition] = []
    for asset in assets:
        asset = cast("AssetsDefinition", asset)
        items = list(asset.group_names_by_key.items())
        if len(items) != 1:
            msg = f"asset has more than 1 group: {items}"
            raise RuntimeError(msg)
        asset_key, group_name = items[0]
        asset_metadata_dict = dict(asset.metadata_by_key.items())
        if "entity_type" in asset_metadata_dict.get(asset_key, {}):
            entity_name = asset_metadata_dict[asset_key]["entity_type"].replace(
                "_", "-"
            )
            try:
                rules_for_asset = load_asset_check_from_settings(
                    group_name, entity_name
                )
            except PermissionError:
                continue

            for rule in rules_for_asset.rules:
                created_check = create_asset_check(
                    asset_key,
                    group_name,
                    entity_name,
                    rule.fail_if,
                    rule.target_type,
                )
                checks.append(created_check)

    publishing_group_names = ["invenio", "downloadable_files", "datenkompass"]
    extractor_group_names = {
        group
        for asset in assets
        for group in cast("AssetsDefinition", asset).group_names_by_key.values()
        if group
        not in [
            "default",
            "consent_mailer",
            *publishing_group_names,
            *settings.skip_extractors,
        ]
    }

    jobs = [
        define_asset_job(
            group_name,
            AssetSelection.groups(group_name).upstream(),
            tags={"job_category": "extractor"},
        )
        for group_name in extractor_group_names
    ]

    sensors = []
    schedules = []

    if settings.schedule_enabled:
        schedules = [
            ScheduleDefinition(
                job=job,
                cron_schedule=settings.schedule,
                default_status=DefaultScheduleStatus.RUNNING,
            )
            for job in jobs
        ]

    jobs.append(
        define_asset_job(
            "all_extractors",
            AssetSelection.groups(*extractor_group_names).upstream(),
            tags={"job_category": "extractor"},
        )
    )

    # configure consent mailer
    consent_mailer_job = define_asset_job(
        "consent_mailer",
        AssetSelection.groups("consent_mailer").upstream(),
        tags={"job_category": "consent_mailer"},
    )
    jobs.append(consent_mailer_job)
    if settings.schedule_enabled and settings.consent_mailer.schedule:
        schedules.append(
            ScheduleDefinition(
                job=consent_mailer_job,
                cron_schedule=settings.consent_mailer.schedule,
                default_status=DefaultScheduleStatus.RUNNING,
            )
        )

    # Add the publishing jobs, defined by and triggered via the monitor sensor
    sensors.append(build_monitor_jobs_sensor(publishing_group_names))

    # Define dagster code location
    return Definitions(
        assets=assets,
        asset_checks=checks,
        jobs=jobs,
        resources=resources,
        schedules=schedules,
        sensors=sensors,
    )
