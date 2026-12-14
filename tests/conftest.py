from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from ecom.generator import GeneratorConfig, generate

# Small but complete: every defect class still occurs, every run takes seconds.
SMALL = GeneratorConfig(n_orders=4_000, start=date(2024, 1, 1), end=date(2024, 3, 31), seed=7)


@pytest.fixture(scope="session")
def small_landing(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict]:
    """A generated landing zone shared by all tests (treat as read-only)."""
    root = tmp_path_factory.mktemp("landing")
    manifest = generate(SMALL, root)
    return root, manifest


@pytest.fixture
def landing_copy(small_landing: tuple[Path, dict], tmp_path: Path) -> Path:
    """A private, writable copy of the small landing zone."""
    import shutil

    src, _ = small_landing
    dst = tmp_path / "landing"
    shutil.copytree(src, dst)
    return dst
