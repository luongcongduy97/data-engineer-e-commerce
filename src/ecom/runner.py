"""Run the Dagster job in-process (used by the CLI, the demo and the end-to-end tests)."""

from __future__ import annotations

import json
import os
import platform
import time
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta
from importlib.metadata import version
from pathlib import Path

import dagster as dg
import duckdb

from ecom.charts import runtime_chart
from ecom.definitions import PIPELINE_JOB, build_definitions
from ecom.generator import GeneratorConfig, generate
from ecom.settings import DBT_PROJECT_DIR, Paths

STEP_LABELS = {"bronze_ingest": "bronze", "dbt_models": "dbt", "reports__readme_charts": "charts"}


@dataclass
class RunSummary:
    run_id: str
    success: bool
    as_of: str | None
    seconds: float
    steps: dict[str, float] = field(default_factory=dict)
    batches: int = 0


def _instance() -> dg.DagsterInstance:
    # With DAGSTER_HOME set, runs are recorded and visible in `dagster dev`.
    if os.environ.get("DAGSTER_HOME"):
        return dg.DagsterInstance.get()
    return dg.DagsterInstance.ephemeral()


def _step_durations(instance: dg.DagsterInstance, run_id: str) -> dict[str, float]:
    starts: dict[str, float] = {}
    durations: dict[str, float] = {}
    for entry in instance.all_logs(run_id):
        event = entry.dagster_event
        if event is None or event.step_key is None:
            continue
        if event.event_type == dg.DagsterEventType.STEP_START:
            starts[event.step_key] = entry.timestamp
        elif event.event_type in (
            dg.DagsterEventType.STEP_SUCCESS,
            dg.DagsterEventType.STEP_FAILURE,
        ):
            label = STEP_LABELS.get(event.step_key, event.step_key)
            durations[label] = round(
                entry.timestamp - starts.get(event.step_key, entry.timestamp), 2
            )
    return durations


def run_pipeline(
    as_of: date | None = None, *, full_refresh: bool = False, paths: Paths | None = None
) -> RunSummary:
    """Execute the `ecom_pipeline` job once and return timing information."""
    paths = paths or Paths.from_env()
    job = build_definitions(paths).resolve_job_def(PIPELINE_JOB)
    instance = _instance()
    run_config = {
        "ops": {
            "bronze_ingest": {"config": {"as_of": as_of.isoformat() if as_of else None}},
            "dbt_models": {"config": {"full_refresh": full_refresh}},
        },
        "loggers": {"console": {"config": {"log_level": "INFO"}}},
    }
    started = time.perf_counter()
    result = job.execute_in_process(run_config=run_config, instance=instance, raise_on_error=False)
    seconds = round(time.perf_counter() - started, 2)
    batches = 0
    for mat in result.asset_materializations_for_node("bronze_ingest"):
        if mat.asset_key == dg.AssetKey(["bronze", "_load_log"]):
            batches = int(mat.metadata["batches_loaded_this_run"].value)
    return RunSummary(
        run_id=result.run_id,
        success=result.success,
        as_of=as_of.isoformat() if as_of else None,
        seconds=seconds,
        steps=_step_durations(instance, result.run_id),
        batches=batches,
    )


def _machine() -> dict:
    memory_gb = None
    try:
        pages = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        memory_gb = round(pages / 1024**3)
    except (ValueError, OSError, AttributeError):
        pass
    return {
        "cpus": os.cpu_count(),
        "memory_gb": memory_gb,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "duckdb": version("duckdb"),
        "dbt-core": version("dbt-core"),
        "dagster": version("dagster"),
    }


def _warehouse_counts(db: Path) -> dict[str, int]:
    tables = [
        "bronze.orders_raw",
        "silver.stg_orders",
        "silver.stg_order_lines",
        "gold.fact_orders",
        "gold.fact_order_lines",
        "gold.dim_customers",
        "gold.dim_products",
    ]
    with duckdb.connect(str(db), read_only=True) as con:
        return {t: con.execute(f"select count(*) from {t}").fetchall()[0][0] for t in tables}


def _dbt_results() -> dict[str, int]:
    results = json.loads((DBT_PROJECT_DIR / "target" / "run_results.json").read_text())["results"]
    counts: dict[str, int] = {}
    for r in results:
        kind = r["unique_id"].split(".")[0]
        key = f"{kind}_{r['status']}"
        counts[key] = counts.get(key, 0) + 1
    return counts


def demo(n_orders: int = 1_000_000, seed: int = 42, daily_runs: int = 7) -> dict:
    """Generate data, back-fill all but the last `daily_runs` days, then run day by day."""
    paths = Paths.from_env()
    cfg = GeneratorConfig(n_orders=n_orders, seed=seed)

    started = time.perf_counter()
    manifest = generate(cfg, paths.landing_dir)
    generate_seconds = round(time.perf_counter() - started, 2)
    print(f"generated {n_orders:,} orders in {generate_seconds}s -> {paths.landing_dir}")

    for suffix in ("", ".wal"):  # the demo always starts from an empty warehouse
        Path(f"{paths.warehouse_path}{suffix}").unlink(missing_ok=True)

    first_daily = cfg.end - timedelta(days=daily_runs - 1)
    initial = run_pipeline(first_daily - timedelta(days=1), paths=paths)
    print(f"initial back-fill through {initial.as_of}: {initial.seconds}s {initial.steps}")
    if not initial.success:
        raise SystemExit("initial run failed")
    runs: list[RunSummary] = []
    for i in range(daily_runs):
        run = run_pipeline(first_daily + timedelta(days=i), paths=paths)
        print(f"daily run as of {run.as_of}: {run.seconds}s {run.steps}")
        if not run.success:
            raise SystemExit(f"daily run {run.as_of} failed")
        runs.append(run)

    benchmark = {
        "orders": n_orders,
        "seed": seed,
        "machine": _machine(),
        "generate_seconds": generate_seconds,
        "generated": manifest["counts"],
        "initial_run": asdict(initial),
        "daily_runs": [asdict(r) for r in runs],
        "warehouse_rows": _warehouse_counts(paths.warehouse_path),
        "warehouse_size_mb": round(paths.warehouse_path.stat().st_size / 1024**2, 1),
        "dbt_last_run": _dbt_results(),
    }
    out = paths.charts_dir.parent / "benchmark.json"
    out.write_text(json.dumps(benchmark, indent=2) + "\n")
    runtime_chart(benchmark, paths.charts_dir)
    print(f"benchmark written to {out}")
    return benchmark
