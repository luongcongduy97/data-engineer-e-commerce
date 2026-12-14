"""Dagster resources."""

from __future__ import annotations

import os
from pathlib import Path

import dagster as dg

from ecom.settings import Paths


class Warehouse(dg.ConfigurableResource):
    """Where the landing files, the DuckDB warehouse and the chart output live."""

    duckdb_path: str
    landing_dir: str
    charts_dir: str

    @classmethod
    def from_paths(cls, paths: Paths) -> Warehouse:
        return cls(
            duckdb_path=str(paths.warehouse_path),
            landing_dir=str(paths.landing_dir),
            charts_dir=str(paths.charts_dir),
        )

    @property
    def database(self) -> Path:
        return Path(self.duckdb_path)

    def export_for_dbt(self) -> None:
        """dbt (a subprocess) reads the warehouse path from ECOM_DUCKDB_PATH."""
        os.environ["ECOM_DUCKDB_PATH"] = self.duckdb_path
