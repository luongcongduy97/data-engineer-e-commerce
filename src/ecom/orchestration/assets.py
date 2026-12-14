"""Software-defined assets: landing -> bronze -> silver/gold (dbt) -> charts.

No `from __future__ import annotations` here: Dagster inspects the real type
annotations of asset functions to build their config and resource schemas.
"""

import time
from collections.abc import Iterator, Mapping
from datetime import date
from pathlib import Path
from typing import Any

import dagster as dg
import duckdb
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from ecom import bronze
from ecom.charts import render_charts
from ecom.orchestration.resources import Warehouse
from ecom.settings import DBT_PROJECT_DIR, dbt_executable

# --------------------------------------------------------------------------- landing

LANDING_DESCRIPTIONS = {
    "orders": "Order documents (JSON lines, gzip) dropped daily by the order service.",
    "customers": "Customer records (CSV) dropped daily by the CRM.",
    "products": "Product records (CSV) dropped daily by the catalogue service.",
}

landing_specs = [
    dg.AssetSpec(
        key=["landing", feed],
        description=LANDING_DESCRIPTIONS[feed],
        group_name="landing",
        kinds={"file"},
    )
    for feed in bronze.FEEDS
]

# --------------------------------------------------------------------------- bronze

BRONZE_TABLES: dict[str, list[str]] = {
    "orders_raw": ["orders"],
    "customers_raw": ["customers"],
    "products_raw": ["products"],
    "rejected_records": list(bronze.FEEDS),
    "_load_log": list(bronze.FEEDS),
}
MAX_INVALID_LINE_SHARE = 0.001


class IngestConfig(dg.Config):
    as_of: str | None = None  # YYYY-MM-DD; load batches up to this day (default: all)


@dg.multi_asset(
    name="bronze_ingest",
    specs=[
        dg.AssetSpec(
            key=["bronze", table],
            deps=[["landing", feed] for feed in feeds],
            group_name="bronze",
            kinds={"python", "duckdb"},
            description=f"bronze.{table} (raw JSON payload + lineage columns)",
        )
        for table, feeds in BRONZE_TABLES.items()
    ],
    check_specs=[
        dg.AssetCheckSpec(
            name="invalid_line_share_below_threshold",
            asset=["bronze", "orders_raw"],
            description=f"At most {MAX_INVALID_LINE_SHARE:.1%} of order lines may be unparseable.",
        )
    ],
)
def bronze_ingest(
    context: dg.AssetExecutionContext, config: IngestConfig, warehouse: Warehouse
) -> Iterator[dg.MaterializeResult | dg.AssetCheckResult]:
    """Load new, complete landing batches into bronze exactly once."""
    as_of = date.fromisoformat(config.as_of) if config.as_of else None
    started = time.perf_counter()
    result = bronze.ingest(warehouse.database, Path(warehouse.landing_dir), as_of=as_of)
    elapsed = round(time.perf_counter() - started, 2)
    context.log.info(
        f"loaded {result.files_loaded} files from {len(result.batches)} batches in {elapsed}s"
    )

    with duckdb.connect(warehouse.duckdb_path, read_only=True) as con:
        totals = dict(
            con.execute(
                "select feed, sum(rows_loaded) from bronze._load_log group by feed"
            ).fetchall()
        )
        invalid, total = con.execute(
            "select coalesce(sum(rows_rejected), 0), coalesce(sum(rows_loaded + rows_rejected), 0) "
            "from bronze._load_log where feed = 'orders'"
        ).fetchall()[0]

    common = {
        "files_loaded_this_run": result.files_loaded,
        "batches_loaded_this_run": len(result.batches),
        "latest_batch_loaded": result.latest_batch or "none (nothing new)",
        "seconds": elapsed,
    }
    for table, feeds in BRONZE_TABLES.items():
        metadata: dict[str, Any] = dict(common)
        if len(feeds) == 1:
            feed = feeds[0]
            metadata["rows_loaded_this_run"] = result.rows_loaded[feed]
            metadata["rows_rejected_this_run"] = result.rows_rejected[feed]
            metadata["dagster/row_count"] = int(totals.get(feed, 0) or 0)
        yield dg.MaterializeResult(asset_key=["bronze", table], metadata=metadata)

    share = (invalid / total) if total else 0.0
    yield dg.AssetCheckResult(
        asset_key=["bronze", "orders_raw"],
        check_name="invalid_line_share_below_threshold",
        passed=share <= MAX_INVALID_LINE_SHARE,
        metadata={"invalid_lines": int(invalid), "total_lines": int(total), "share": share},
    )


# --------------------------------------------------------------------------- dbt

dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR, dbt_executable=dbt_executable()
)
dbt_project.prepare_if_dev()  # re-parses the project under `dagster dev`
if not dbt_project.manifest_path.exists():  # e.g. fresh clone, CI, `ecom run`
    dbt_project.preparer.prepare(dbt_project)


class EcomDbtTranslator(DagsterDbtTranslator):
    """dbt nodes become <schema>/<name> assets, grouped by medallion layer."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            return dg.AssetKey([dbt_resource_props["source_name"], dbt_resource_props["name"]])
        return dg.AssetKey([dbt_resource_props["schema"], dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        if dbt_resource_props["resource_type"] == "source":
            return "bronze"
        return dbt_resource_props["schema"]


class DbtBuildConfig(dg.Config):
    full_refresh: bool = False  # rebuild incremental models from scratch


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=EcomDbtTranslator(),
    name="dbt_models",
)
def dbt_models(
    context: dg.AssetExecutionContext,
    dbt: DbtCliResource,
    warehouse: Warehouse,
    config: DbtBuildConfig,
) -> Iterator[Any]:
    """`dbt build`: seeds, models, unit tests and data tests in dependency order."""
    warehouse.export_for_dbt()
    args = ["build", "--full-refresh"] if config.full_refresh else ["build"]
    # A fixed target path (instead of one per run) lets dbt reuse its partial-parse
    # cache, which saves several seconds per run. Runs never overlap (see dagster.yaml).
    yield from dbt.cli(args, context=context, target_path=Path("target")).stream()


# --------------------------------------------------------------------------- charts

REPORT_KEYS = [
    dg.AssetKey(["gold", name])
    for name in (
        "rpt_daily_sales",
        "rpt_category_monthly",
        "rpt_cohort_retention",
        "rpt_data_quality",
    )
]


@dg.asset(
    key=["reports", "readme_charts"],
    deps=REPORT_KEYS,
    group_name="reports",
    kinds={"python"},
    description="PNG charts rendered from the gold report tables (embedded in the README).",
)
def readme_charts(context: dg.AssetExecutionContext, warehouse: Warehouse) -> dg.MaterializeResult:
    paths = render_charts(warehouse.database, Path(warehouse.charts_dir))
    for path in paths:
        context.log.info(f"wrote {path}")
    return dg.MaterializeResult(metadata={"files": [str(p) for p in paths]})
