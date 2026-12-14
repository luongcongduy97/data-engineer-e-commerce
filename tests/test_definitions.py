from __future__ import annotations

from datetime import date

import dagster as dg

from ecom.definitions import (
    PIPELINE_JOB,
    build_definitions,
    latest_complete_batch,
    new_batch_sensor,
)
from ecom.orchestration.resources import Warehouse
from ecom.settings import Paths


def _paths(tmp_path) -> Paths:
    return Paths(
        data_dir=tmp_path,
        landing_dir=tmp_path / "landing",
        warehouse_path=tmp_path / "wh.duckdb",
        charts_dir=tmp_path / "images",
    )


def test_definitions_load(tmp_path):
    defs = build_definitions(_paths(tmp_path))
    dg.Definitions.validate_loadable(defs)
    job = defs.resolve_job_def(PIPELINE_JOB)
    keys = {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}
    for expected in [
        "landing/orders",
        "bronze/orders_raw",
        "silver/stg_orders",
        "gold/fact_order_lines",
        "gold/dim_customers",
        "gold/rpt_data_quality",
        "reports/readme_charts",
    ]:
        assert expected in keys
    assert job is not None


def test_dbt_sources_are_wired_to_the_bronze_assets(tmp_path):
    graph = build_definitions(_paths(tmp_path)).resolve_asset_graph()
    parents = graph.get(dg.AssetKey(["silver", "stg_orders"])).parent_keys
    assert dg.AssetKey(["bronze", "orders_raw"]) in parents


def test_latest_complete_batch_ignores_unfinished_batches(small_landing, landing_copy):
    assert latest_complete_batch(small_landing[0]) == date(2024, 3, 31)
    (landing_copy / "orders" / "batch_date=2024-03-31" / "_SUCCESS").unlink()
    assert latest_complete_batch(landing_copy) == date(2024, 3, 30)


def test_sensor_requests_one_run_per_new_batch(small_landing, tmp_path):
    landing, _ = small_landing
    warehouse = Warehouse(
        duckdb_path=str(tmp_path / "wh.duckdb"), landing_dir=str(landing), charts_dir=str(tmp_path)
    )
    first = new_batch_sensor(dg.build_sensor_context(cursor=None), warehouse=warehouse)
    assert isinstance(first, dg.RunRequest) and first.run_key == "batch-2024-03-31"
    again = new_batch_sensor(dg.build_sensor_context(cursor="2024-03-31"), warehouse=warehouse)
    assert isinstance(again, dg.SkipReason)
