"""Dagster code location: `dagster dev -m ecom.definitions`."""

from datetime import date
from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource

from ecom.orchestration.assets import (
    bronze_ingest,
    dbt_models,
    dbt_project,
    landing_specs,
    readme_charts,
)
from ecom.orchestration.resources import Warehouse
from ecom.settings import Paths, dbt_executable

PIPELINE_JOB = "ecom_pipeline"

pipeline_job = dg.define_asset_job(
    name=PIPELINE_JOB,
    selection=dg.AssetSelection.groups("bronze", "silver", "gold", "reports"),
    description="Ingest new landing batches, build and test silver/gold with dbt, render charts.",
    tags={"warehouse": "duckdb"},
)

daily_schedule = dg.ScheduleDefinition(
    name="daily_after_extracts",
    job=pipeline_job,
    cron_schedule="30 6 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    description="Daily run after the upstream systems have dropped their extracts.",
)


def latest_complete_batch(landing_dir: Path) -> date | None:
    """Newest batch date whose order feed has its _SUCCESS marker."""
    orders = landing_dir / "orders"
    if not orders.is_dir():
        return None
    dates = [
        date.fromisoformat(p.name.split("=", 1)[1])
        for p in orders.iterdir()
        if p.name.startswith("batch_date=") and (p / "_SUCCESS").exists()
    ]
    return max(dates, default=None)


@dg.sensor(
    job=pipeline_job,
    minimum_interval_seconds=60,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Event-driven alternative to the schedule: run when a new batch lands.",
)
def new_batch_sensor(context: dg.SensorEvaluationContext, warehouse: Warehouse):
    latest = latest_complete_batch(Path(warehouse.landing_dir))
    if latest is None or (context.cursor and latest.isoformat() <= context.cursor):
        return dg.SkipReason("no new complete batch in the landing zone")
    context.update_cursor(latest.isoformat())
    return dg.RunRequest(run_key=f"batch-{latest.isoformat()}")


def build_definitions(paths: Paths | None = None) -> dg.Definitions:
    paths = paths or Paths.from_env()
    return dg.Definitions(
        assets=[*landing_specs, bronze_ingest, dbt_models, readme_charts],
        jobs=[pipeline_job],
        schedules=[daily_schedule],
        sensors=[new_batch_sensor],
        resources={
            "warehouse": Warehouse.from_paths(paths),
            "dbt": DbtCliResource(project_dir=dbt_project, dbt_executable=dbt_executable()),
        },
    )


defs = build_definitions()
