"""Bronze layer: copy landing files into DuckDB exactly once, untouched.

Design rules
------------
* **Schema-on-read.** Each record is stored as a JSON ``payload`` plus lineage
  columns. A new or renamed source column can never break ingestion; typing
  and cleaning happen in the silver layer (dbt).
* **Exactly-once per file.** All files of a batch date are loaded in one
  transaction together with their rows in ``bronze._load_log``. Re-running the
  loader is a no-op; a crash leaves no half-loaded batch behind.
* **Only complete batches.** A batch folder is picked up only once the
  producer has written its ``_SUCCESS`` marker.
* **Immutable landing zone.** A file whose content changes after it was loaded
  is reported as an error instead of being silently re-loaded.
* **Nothing is dropped.** Lines that are not valid JSON (or CSV rows with the
  wrong number of fields) go to ``bronze.rejected_records`` with the raw text.
* **Monotonic load ids.** ``_load_id`` increases with every file, in
  (batch_date, feed) order. Silver models use it as their incremental
  watermark, which is robust to late-arriving data (unlike event time).
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import duckdb
import pyarrow as pa

FEEDS: tuple[str, ...] = ("products", "customers", "orders")  # load order within a batch
BATCH_DIR = re.compile(r"^batch_date=(\d{4}-\d{2}-\d{2})$")

DDL = """
create schema if not exists bronze;

create table if not exists bronze._load_log (
    load_id      bigint primary key,
    feed         varchar   not null,
    batch_date   date      not null,
    source_file  varchar   not null unique,
    sha256       varchar   not null,
    rows_loaded  bigint    not null,
    rows_rejected bigint   not null,
    loaded_at    timestamp not null
);

create table if not exists bronze.rejected_records (
    feed          varchar not null,
    raw_record    varchar,
    reason        varchar not null,
    _load_id      bigint  not null,
    _batch_date   date    not null,
    _source_file  varchar not null,
    _line_number  bigint  not null,
    _loaded_at    timestamp not null
);
"""

RAW_TABLE_DDL = """
create table if not exists bronze.{feed}_raw (
    payload       json    not null,
    _load_id      bigint  not null,
    _batch_date   date    not null,
    _source_file  varchar not null,
    _line_number  bigint  not null,
    _loaded_at    timestamp not null
);
"""


class LandingFileChangedError(RuntimeError):
    """A file that was already loaded has different content now."""


@dataclass(frozen=True, order=True)
class LandingFile:
    batch_date: date
    feed_order: int
    feed: str
    path: Path
    relative_path: str


@dataclass
class IngestResult:
    files_loaded: int = 0
    rows_loaded: dict[str, int] = field(default_factory=lambda: dict.fromkeys(FEEDS, 0))
    rows_rejected: dict[str, int] = field(default_factory=lambda: dict.fromkeys(FEEDS, 0))
    batches: list[str] = field(default_factory=list)

    @property
    def latest_batch(self) -> str | None:
        return max(self.batches) if self.batches else None


def discover(landing_dir: Path, as_of: date | None = None) -> list[LandingFile]:
    """List complete landing files, oldest batch first."""
    files: list[LandingFile] = []
    for feed_order, feed in enumerate(FEEDS):
        feed_dir = landing_dir / feed
        if not feed_dir.is_dir():
            continue
        for batch_dir in feed_dir.iterdir():
            match = BATCH_DIR.match(batch_dir.name)
            if not match or not (batch_dir / "_SUCCESS").exists():
                continue
            batch_date = date.fromisoformat(match.group(1))
            if as_of is not None and batch_date > as_of:
                continue
            for path in sorted(batch_dir.iterdir()):
                if path.name.startswith(("_", ".")) or not path.is_file():
                    continue
                rel = path.relative_to(landing_dir).as_posix()
                files.append(LandingFile(batch_date, feed_order, feed, path, rel))
    return sorted(files)


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)
    for feed in FEEDS:
        con.execute(RAW_TABLE_DDL.format(feed=feed))


def _read_records(file: LandingFile, data: bytes) -> tuple[list[str | None], list[str]]:
    """Return (payload_or_None, raw_text) per record; None marks a record that cannot be parsed."""
    if file.path.name.endswith(".jsonl.gz"):
        text = gzip.decompress(data).decode("utf-8")
        raw = [line for line in text.split("\n") if line.strip()]
        return list(raw), raw  # JSON validity is checked inside DuckDB
    if file.path.name.endswith(".csv"):
        reader = csv.reader(io.StringIO(data.decode("utf-8")))
        header = next(reader, None) or []
        payloads: list[str | None] = []
        raw: list[str] = []
        for row in reader:
            raw.append(",".join(row))
            if len(row) != len(header):
                payloads.append(None)
                continue
            record = {k: (v if v != "" else None) for k, v in zip(header, row, strict=True)}
            payloads.append(json.dumps(record, ensure_ascii=False))
        return payloads, raw
    raise ValueError(f"unsupported landing file type: {file.path.name}")


def _scalar(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None):
    # fetchall() fully consumes the result, which DuckDB >= 2.0 requires before the next statement.
    return con.execute(sql, params or []).fetchall()[0][0]


def _load_file(
    con: duckdb.DuckDBPyConnection, file: LandingFile, data: bytes, sha: str, load_id: int
) -> tuple[int, int]:
    """Insert one file and its load-log row. Runs inside the caller's transaction."""
    payloads, raw = _read_records(file, data)
    loaded_at = datetime.now().replace(microsecond=0)
    con.register(
        "incoming",
        pa.table(
            {
                "payload": pa.array(payloads, pa.string()),
                "raw_record": pa.array(raw, pa.string()),
                "line_number": pa.array(range(1, len(raw) + 1), pa.int64()),
            }
        ),
    )
    con.execute(
        """
        create or replace temp table staged as
        select *, coalesce(json_valid(payload), false) as is_valid from incoming
        """
    )
    con.unregister("incoming")
    params = [load_id, file.batch_date, file.relative_path, loaded_at]
    con.execute(
        f"""
        insert into bronze.{file.feed}_raw
        select payload::json, ?, ?, ?, line_number, ?
        from staged
        where is_valid
        """,
        params,
    )
    con.execute(
        """
        insert into bronze.rejected_records
        select ?, raw_record,
               case when payload is null then 'unparseable_csv_row' else 'invalid_json' end,
               ?, ?, ?, line_number, ?
        from staged
        where not is_valid
        """,
        [file.feed, *params],
    )
    rejected = _scalar(con, "select count(*) from staged where not is_valid")
    loaded = len(raw) - rejected
    con.execute(
        "insert into bronze._load_log values (?, ?, ?, ?, ?, ?, ?, ?)",
        [load_id, file.feed, file.batch_date, file.relative_path, sha, loaded, rejected, loaded_at],
    )
    return loaded, rejected


def ingest(
    warehouse: Path | duckdb.DuckDBPyConnection,
    landing_dir: Path,
    as_of: date | None = None,
) -> IngestResult:
    """Load every complete landing file not loaded yet (up to ``as_of``).

    All files of one batch date are committed in a single transaction together
    with their load-log rows: a batch is either fully loaded or not at all.
    """
    own_connection = not isinstance(warehouse, duckdb.DuckDBPyConnection)
    if own_connection:
        Path(warehouse).parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(str(warehouse))
    else:
        con = warehouse
    try:
        # Larger WAL before auto-checkpointing: a back-fill commits hundreds of
        # small batches, and checkpointing after each of them dominates run time.
        con.execute("set checkpoint_threshold = '256MB'")
        ensure_schema(con)
        already = dict(con.execute("select source_file, sha256 from bronze._load_log").fetchall())
        pending: dict[date, list[tuple[LandingFile, bytes, str]]] = {}
        for file in discover(Path(landing_dir), as_of):
            data = file.path.read_bytes()
            sha = hashlib.sha256(data).hexdigest()
            if file.relative_path in already:
                if already[file.relative_path] != sha:
                    raise LandingFileChangedError(
                        f"{file.relative_path} changed after it was loaded; landing files are "
                        "immutable. Publish a new batch instead of rewriting an old one."
                    )
                continue
            pending.setdefault(file.batch_date, []).append((file, data, sha))

        result = IngestResult()
        for batch_date in sorted(pending):
            con.execute("begin transaction")
            try:
                next_id = _scalar(con, "select coalesce(max(load_id), 0) + 1 from bronze._load_log")
                for offset, (file, data, sha) in enumerate(pending[batch_date]):
                    loaded, rejected = _load_file(con, file, data, sha, next_id + offset)
                    result.files_loaded += 1
                    result.rows_loaded[file.feed] += loaded
                    result.rows_rejected[file.feed] += rejected
                con.execute("commit")
            except Exception:
                con.execute("rollback")
                raise
            result.batches.append(batch_date.isoformat())
        if pending:
            con.execute("checkpoint")
        return result
    finally:
        if own_connection:
            con.close()


def loaded_batches(con: duckdb.DuckDBPyConnection) -> Iterable[tuple[str, date, int]]:
    return con.execute(
        "select feed, max(batch_date), count(*) from bronze._load_log group by feed order by feed"
    ).fetchall()
