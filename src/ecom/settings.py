"""Filesystem layout of the project.

Every path can be overridden with an environment variable so tests and CI can
run the whole pipeline inside a temporary directory without touching ``data/``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = REPO_ROOT / "dbt"


@dataclass(frozen=True)
class Paths:
    data_dir: Path
    landing_dir: Path
    warehouse_path: Path
    charts_dir: Path

    @classmethod
    def from_env(cls) -> Paths:
        data_dir = Path(os.environ.get("ECOM_DATA_DIR", REPO_ROOT / "data")).resolve()
        landing_dir = Path(os.environ.get("ECOM_LANDING_DIR", data_dir / "landing")).resolve()
        warehouse = Path(
            os.environ.get("ECOM_DUCKDB_PATH", data_dir / "warehouse" / "ecom.duckdb")
        ).resolve()
        charts_dir = Path(os.environ.get("ECOM_CHARTS_DIR", REPO_ROOT / "docs" / "images"))
        return cls(
            data_dir=data_dir,
            landing_dir=landing_dir,
            warehouse_path=warehouse,
            charts_dir=charts_dir.resolve(),
        )

    def export_for_dbt(self) -> None:
        """dbt reads the warehouse location from the environment (see dbt/profiles.yml)."""
        os.environ["ECOM_DUCKDB_PATH"] = str(self.warehouse_path)
