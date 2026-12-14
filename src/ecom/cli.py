"""Command line entry point: `ecom <command>` (or `python -m ecom <command>`)."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

from ecom.settings import Paths


def _date(value: str) -> date:
    return date.fromisoformat(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ecom", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="write synthetic landing files")
    gen.add_argument("--orders", type=int, default=1_000_000)
    gen.add_argument("--seed", type=int, default=42)
    gen.add_argument("--start", type=_date, default=date(2024, 1, 1))
    gen.add_argument("--end", type=_date, default=date(2024, 12, 31))
    gen.add_argument("--out", type=Path, default=None, help="landing directory")

    run = sub.add_parser("run", help="run the Dagster pipeline once (in-process)")
    run.add_argument("--as-of", type=_date, default=None, help="load batches up to this day")
    run.add_argument("--full-refresh", action="store_true", help="rebuild incremental models")

    demo = sub.add_parser("demo", help="generate, back-fill, then run day by day; write benchmark")
    demo.add_argument("--orders", type=int, default=1_000_000)
    demo.add_argument("--seed", type=int, default=42)
    demo.add_argument("--daily-runs", type=int, default=7)

    sub.add_parser("charts", help="render the README charts from the warehouse")

    args = parser.parse_args(argv)
    paths = Paths.from_env()

    if args.command == "generate":
        from ecom.generator import GeneratorConfig, generate

        cfg = GeneratorConfig(n_orders=args.orders, seed=args.seed, start=args.start, end=args.end)
        manifest = generate(cfg, args.out or paths.landing_dir)
        print(json.dumps(manifest["counts"], indent=2))
        return 0

    if args.command == "run":
        from ecom.runner import run_pipeline

        summary = run_pipeline(args.as_of, full_refresh=args.full_refresh, paths=paths)
        print(json.dumps(summary.__dict__, indent=2))
        return 0 if summary.success else 1

    if args.command == "demo":
        from ecom.runner import demo as run_demo

        run_demo(args.orders, args.seed, args.daily_runs)
        return 0

    if args.command == "charts":
        from ecom.charts import render_charts

        for path in render_charts(paths.warehouse_path, paths.charts_dir):
            print(path)
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
