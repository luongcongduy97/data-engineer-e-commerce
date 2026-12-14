from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import pytest

from ecom import bronze


def _count(db: Path, sql: str) -> int:
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(sql).fetchall()[0][0]


def test_ingest_is_idempotent(small_landing, tmp_path):
    landing, manifest = small_landing
    db = tmp_path / "wh.duckdb"
    first = bronze.ingest(db, landing)
    second = bronze.ingest(db, landing)

    assert first.files_loaded > 0
    assert second.files_loaded == 0
    delivered = manifest["counts"]["order_records_delivered"]
    malformed = manifest["counts"]["order_malformed_lines"]
    assert _count(db, "select count(*) from bronze.orders_raw") == delivered - malformed
    assert _count(db, "select count(*) from bronze.rejected_records") == malformed
    assert (
        _count(db, "select count(*) from bronze.customers_raw")
        == manifest["counts"]["customer_records"]
    )


def test_as_of_loads_batches_in_order_with_monotonic_load_ids(small_landing, tmp_path):
    landing, _ = small_landing
    db = tmp_path / "wh.duckdb"
    early = bronze.ingest(db, landing, as_of=date(2024, 1, 31))
    assert early.latest_batch == "2024-01-31"
    assert _count(db, "select max(batch_date) = date '2024-01-31' from bronze._load_log")

    bronze.ingest(db, landing)
    # load ids follow (batch_date, feed) order, whatever the number of runs
    assert (
        _count(
            db,
            """
        select count(*) from (
            select load_id,
                   row_number() over (
                       order by batch_date,
                                case feed when 'products' then 0
                                          when 'customers' then 1 else 2 end
                   ) as expected
            from bronze._load_log
        ) where load_id <> expected
        """,
        )
        == 0
    )


def test_incomplete_batch_is_not_loaded(landing_copy, tmp_path):
    (landing_copy / "orders" / "batch_date=2024-03-31" / "_SUCCESS").unlink()
    db = tmp_path / "wh.duckdb"
    bronze.ingest(db, landing_copy)
    assert (
        _count(
            db,
            "select count(*) from bronze._load_log "
            "where feed = 'orders' and batch_date = '2024-03-31'",
        )
        == 0
    )


def test_rewritten_landing_file_is_an_error(landing_copy, tmp_path):
    db = tmp_path / "wh.duckdb"
    bronze.ingest(db, landing_copy)
    target = next((landing_copy / "customers").rglob("*.csv"))
    target.write_text(target.read_text() + "999999,X,Y,x@example.com,VN,Hanoi,plus,,\n")
    with pytest.raises(bronze.LandingFileChangedError):
        bronze.ingest(db, landing_copy)


def test_failed_batch_is_rolled_back_completely(landing_copy, tmp_path, monkeypatch):
    db = tmp_path / "wh.duckdb"
    bronze.ingest(db, landing_copy, as_of=date(2024, 1, 10))
    before = _count(db, "select count(*) from bronze.orders_raw")

    real_load = bronze._load_file

    def flaky(con, file, *args):
        if file.feed == "orders" and file.batch_date == date(2024, 1, 11):
            raise RuntimeError("disk full")
        return real_load(con, file, *args)

    monkeypatch.setattr(bronze, "_load_file", flaky)
    with pytest.raises(RuntimeError):
        bronze.ingest(db, landing_copy, as_of=date(2024, 1, 11))

    # customers/products of 2024-01-11 were inserted before the failure: rolled back too
    assert _count(db, "select count(*) from bronze._load_log where batch_date = '2024-01-11'") == 0
    assert _count(db, "select count(*) from bronze.orders_raw") == before

    monkeypatch.setattr(bronze, "_load_file", real_load)
    assert bronze.ingest(db, landing_copy, as_of=date(2024, 1, 11)).batches == ["2024-01-11"]


def test_csv_row_with_wrong_field_count_is_rejected(tmp_path):
    batch = tmp_path / "landing" / "products" / "batch_date=2024-01-01"
    batch.mkdir(parents=True)
    (batch / "products_2024-01-01.csv").write_text(
        "product_id,product_name,category\n1,Desk Lamp,Home & Kitchen\n2,broken row\n"
    )
    (batch / "_SUCCESS").touch()
    db = tmp_path / "wh.duckdb"
    result = bronze.ingest(db, tmp_path / "landing")
    assert result.rows_loaded["products"] == 1
    assert result.rows_rejected["products"] == 1
    assert (
        _count(
            db, "select count(*) from bronze.rejected_records where reason = 'unparseable_csv_row'"
        )
        == 1
    )


def test_payload_keeps_unknown_columns(tmp_path):
    batch = tmp_path / "landing" / "customers" / "batch_date=2024-01-01"
    batch.mkdir(parents=True)
    (batch / "customers_2024-01-01.csv").write_text("customer_id,loyalty_points\n1,250\n")
    (batch / "_SUCCESS").touch()
    db = tmp_path / "wh.duckdb"
    bronze.ingest(db, tmp_path / "landing")
    assert _count(db, "select payload ->> 'loyalty_points' from bronze.customers_raw") == "250"
