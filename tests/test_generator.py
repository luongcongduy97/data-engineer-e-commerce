from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from ecom.generator import GeneratorConfig, generate
from ecom.generator.core import PRODUCT_SCHEMA_CHANGE
from ecom.generator.reference import black_friday


def _digest(root: Path) -> dict[str, str]:
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def test_same_seed_produces_identical_files(small_landing, tmp_path):
    root, _ = small_landing
    from tests.conftest import SMALL

    again = tmp_path / "again"
    generate(SMALL, again)
    assert _digest(root) == _digest(again)


def test_different_seed_produces_different_orders(tmp_path):
    a = generate(GeneratorConfig(n_orders=500, end=date(2024, 1, 31), seed=1), tmp_path / "a")
    b = generate(GeneratorConfig(n_orders=500, end=date(2024, 1, 31), seed=2), tmp_path / "b")
    assert a["ground_truth"] != b["ground_truth"]


def test_every_batch_is_complete_and_daily(small_landing):
    root, manifest = small_landing
    batches = sorted((root / "orders").iterdir())
    assert len(batches) == 91  # one orders batch per day, Jan-Mar 2024
    for batch in batches:
        assert (batch / "_SUCCESS").exists()
        assert list(batch.glob("orders_*.jsonl.gz"))
    assert json.loads((root / "_generator_manifest.json").read_text()) == manifest


def test_injected_defects_are_present_at_roughly_the_configured_rate(tmp_path):
    cfg = GeneratorConfig(n_orders=30_000, seed=3)
    counts = generate(cfg, tmp_path / "l")["counts"]
    versions = counts["order_versions"]
    d = cfg.defects
    assert counts["order_duplicates"] == pytest.approx(versions * d.order_duplicate, rel=0.25)
    assert counts["order_redeliveries"] == pytest.approx(versions * d.order_redelivery, rel=0.3)
    assert counts["order_malformed_lines"] > 0
    assert counts["order_late_records"] > counts["order_redeliveries"]
    assert counts["customer_duplicates"] > 0
    assert counts["customers_late"] > 0
    assert counts["customer_noop_updates"] > 0
    assert counts["product_price_changes"] > 0


def test_orders_only_reference_customers_who_already_signed_up(small_landing):
    root, manifest = small_landing
    n_customers = manifest["config"]["n_customers"]
    con = duckdb.connect()
    violations = con.execute(
        f"""
        with orders as (
            select try_cast(json ->> 'customer_id' as bigint) as customer_id,
                   coalesce(try_strptime(json ->> 'order_ts', '%Y-%m-%dT%H:%M:%S'),
                            try_strptime(json ->> 'order_ts', '%d/%m/%Y %H:%M:%S')) as order_ts
            from read_ndjson_objects('{root}/orders/*/*.jsonl.gz', ignore_errors = true)
        ),
        customers as (
            select customer_id, min(signup_ts) as signup_ts
            from read_csv('{root}/customers/*/*.csv', union_by_name = true)
            group by customer_id
        )
        select count(*)
        from orders o join customers c using (customer_id)
        where o.customer_id <= {n_customers} and o.order_ts < c.signup_ts
        """
    ).fetchall()[0][0]
    assert violations == 0


def test_product_feed_gains_a_column_mid_year(tmp_path):
    root = tmp_path / "l"
    generate(GeneratorConfig(n_orders=2_000, seed=5), root)
    for csv_file in (root / "products").rglob("*.csv"):
        batch = date.fromisoformat(csv_file.parent.name.split("=")[1])
        header = csv_file.read_text().splitlines()[0].split(",")
        assert ("weight_grams" in header) == (batch >= PRODUCT_SCHEMA_CHANGE)


def test_invalid_config_is_rejected():
    with pytest.raises(ValueError):
        GeneratorConfig(n_orders=0)
    with pytest.raises(ValueError):
        GeneratorConfig(start=date(2024, 2, 1), end=date(2024, 1, 1))


@pytest.mark.parametrize(
    ("year", "expected"),
    [(2023, date(2023, 11, 24)), (2024, date(2024, 11, 29)), (2025, date(2025, 11, 28))],
)
def test_black_friday_is_the_day_after_thanksgiving(year, expected):
    assert black_friday(year) == expected
