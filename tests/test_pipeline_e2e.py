"""End-to-end: Dagster -> bronze -> dbt build (all data + unit tests) -> charts.

The key property: loading the data in several incremental runs must give
exactly the same silver and gold tables as loading it all at once, and the
warehouse must reproduce the ground truth recorded by the generator.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import pytest

from ecom.runner import run_pipeline
from ecom.settings import Paths

pytestmark = pytest.mark.e2e

COMPARED_TABLES = [
    "silver.stg_orders",
    "silver.stg_order_lines",
    "silver.stg_customers",
    "silver.stg_products",
    "gold.dim_customers",
    "gold.dim_products",
    "gold.fact_orders",
    "gold.fact_order_lines",
    "gold.rpt_daily_sales",
    "gold.rpt_category_monthly",
    "gold.rpt_cohort_retention",
    "gold.rpt_data_quality",
]


def _paths(landing: Path, root: Path) -> Paths:
    return Paths(
        data_dir=root,
        landing_dir=landing,
        warehouse_path=root / "warehouse.duckdb",
        charts_dir=root / "images",
    )


def _business_columns(con: duckdb.DuckDBPyConnection, catalog: str, table: str) -> str:
    schema, name = table.split(".")
    rows = con.execute(
        """
        select column_name from information_schema.columns
        where table_catalog = ? and table_schema = ? and table_name = ?
          and not starts_with(column_name, '_')      -- lineage columns differ by design
        order by ordinal_position
        """,
        [catalog, schema, name],
    ).fetchall()
    return ", ".join(f'"{c}"' for (c,) in rows)


def _snapshot(db: Path) -> dict[str, int]:
    with duckdb.connect(str(db), read_only=True) as con:
        out = {}
        for table in COMPARED_TABLES:
            cols = _business_columns(con, db.stem, table)
            out[table] = con.execute(
                f"select count(*), coalesce(sum(hash({cols})), 0) from {table}"
            ).fetchall()[0]
        return out


@pytest.fixture(scope="module")
def warehouses(small_landing, tmp_path_factory):
    landing, manifest = small_landing
    incremental = _paths(landing, tmp_path_factory.mktemp("incremental"))
    full = _paths(landing, tmp_path_factory.mktemp("full"))

    runs = [
        run_pipeline(as_of, paths=incremental)
        for as_of in (date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 30), date(2024, 3, 31))
    ]
    runs.append(run_pipeline(paths=full))
    return {"incremental": incremental, "full": full, "runs": runs, "manifest": manifest}


def test_every_run_succeeds_including_all_dbt_tests(warehouses):
    for run in warehouses["runs"]:
        assert run.success, run
        assert set(run.steps) == {"bronze", "dbt", "charts"}


def test_incremental_runs_equal_a_single_full_load(warehouses):
    inc = warehouses["incremental"].warehouse_path
    full = warehouses["full"].warehouse_path
    con = duckdb.connect()
    con.execute(f"attach '{inc}' as inc (read_only)")
    con.execute(f"attach '{full}' as full_load (read_only)")
    for table in COMPARED_TABLES:
        cols = _business_columns(con, "inc", table)
        only_inc, only_full = con.execute(
            f"""
            select
                (select count(*) from (select {cols} from inc.{table}
                                       except all select {cols} from full_load.{table})),
                (select count(*) from (select {cols} from full_load.{table}
                                       except all select {cols} from inc.{table}))
            """
        ).fetchall()[0]
        assert (only_inc, only_full) == (0, 0), table


def test_warehouse_matches_generator_ground_truth(warehouses):
    truth = warehouses["manifest"]["ground_truth"]
    db = warehouses["incremental"].warehouse_path
    with duckdb.connect(str(db), read_only=True) as con:
        q = lambda sql: con.execute(sql).fetchall()  # noqa: E731
        assert q("select count(*) from silver.stg_orders")[0][0] == truth["orders_delivered"]
        assert (
            dict(q("select status, count(*) from silver.stg_orders group by 1"))
            == truth["final_status_counts"]
        )
        assert (
            q("select count(*) from silver.stg_order_lines")[0][0] == truth["order_lines_delivered"]
        )
        assert (
            q("select count(*) from silver.stg_order_lines where rejection_reason is not null")[0][
                0
            ]
            == truth["order_lines_rejected"]
        )
        assert q("select count(*) from gold.fact_order_lines")[0][0] == (
            truth["order_lines_delivered"] - truth["order_lines_rejected"]
        )
        assert (
            q("select count(*) from gold.fact_orders where customer_id is null")[0][0]
            == truth["orders_missing_customer"]
        )


def test_rerun_without_new_data_changes_nothing(warehouses):
    paths = warehouses["incremental"]
    before = _snapshot(paths.warehouse_path)
    run = run_pipeline(paths=paths)
    assert run.success and run.batches == 0
    assert _snapshot(paths.warehouse_path) == before


def test_full_refresh_reproduces_the_incremental_state(warehouses):
    paths = warehouses["incremental"]
    before = _snapshot(paths.warehouse_path)
    assert run_pipeline(paths=paths, full_refresh=True).success
    assert _snapshot(paths.warehouse_path) == before


def test_charts_are_rendered(warehouses):
    images = warehouses["full"].charts_dir
    assert sorted(p.name for p in images.glob("*.png")) == [
        "category_revenue.png",
        "cohort_retention.png",
        "daily_revenue.png",
        "data_quality.png",
    ]
