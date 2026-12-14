# E-commerce order analytics pipeline — DuckDB · dbt · Dagster

[![ci](https://github.com/luongcongduy97/data-engineer-e-commerce/actions/workflows/ci.yml/badge.svg)](https://github.com/luongcongduy97/data-engineer-e-commerce/actions/workflows/ci.yml)

A complete, local-first batch pipeline for a simulated South-East Asian
marketplace: **1 million orders** generated with a fixed seed and deliberately
dirty data, landed as daily files, loaded **exactly once** into a DuckDB
warehouse, modelled **bronze → silver → gold** into a **star schema** with
**incremental** dbt models, orchestrated by **Dagster**, guarded by **93 dbt
tests** and **29 pytest tests**, and turned into the charts below.

Everything runs on a laptop with one command. No cloud account, no API key, no
third-party service: only packages from PyPI.

```bash
make all
```

---

## Contents

- [The problem](#the-problem)
- [Results](#results)
- [Architecture](#architecture)
- [Run it](#run-it)
- [The data and its defects](#the-data-and-its-defects)
- [Layers in detail](#layers-in-detail)
- [Incremental loading](#incremental-loading)
- [Testing and data quality](#testing-and-data-quality)
- [Orchestration](#orchestration)
- [Measured performance](#measured-performance)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Project layout](#project-layout)
- [Limitations and next steps](#limitations-and-next-steps)

---

## The problem

The marketplace sells in six countries (VN, ID, TH, PH, MY, SG). Three upstream
systems drop a daily extract into a landing zone:

| Feed | Format | Content |
|---|---|---|
| Order service | JSON lines, gzip | One **full order document per state change** (`placed` → `delivered` / `cancelled` → `returned`), line items nested inside |
| CRM | CSV | New sign-ups and changed customers (tier upgrades, relocations) |
| Catalogue | CSV | New products and price changes |

Like real feeds, they are unreliable: records are delivered twice, arrive days
late or out of order, lines are truncated, keys are missing or point nowhere,
casing and timestamp formats vary, numbers arrive as strings, and the product
extract changes its schema mid-year.

The business wants **daily revenue, category performance, customer retention
and a data-quality scorecard** — numbers that are correct despite the defects,
refreshed cheaply every day, and reproducible from scratch.

## Results

All charts are rendered by the pipeline itself (`readme_charts` asset) from the
gold layer of the 1M-order run (seed 42).

![Daily net revenue](docs/images/daily_revenue.png)

Net revenue grows through the year, drops during Lunar New Year (February) and
peaks on the mega-sale days: 11.11 ($667.7K), 12.12 ($580.1K) and Black Friday
29 Nov ($514.2K). Over the year: GMV $94.79M, net revenue $80.64M (cancelled
and returned orders excluded), average order value $90.43, cancellation rate
6.51 %, return rate 4.29 %.

![Net revenue by category](docs/images/category_revenue.png)

![Customer retention by sign-up cohort](docs/images/cohort_retention.png)

![Data-quality issues detected and handled](docs/images/data_quality.png)

![Pipeline step duration](docs/images/pipeline_runtime.png)

## Architecture

```mermaid
flowchart LR
    subgraph upstream["Upstream systems (simulated, seed 42)"]
        OS["Order service<br/>JSON lines, gzip"]
        CRM["CRM<br/>CSV"]
        CAT["Catalogue<br/>CSV"]
    end

    subgraph landing["Landing zone · data/landing"]
        L["feed/batch_date=YYYY-MM-DD/<br/>file + _SUCCESS marker"]
    end

    subgraph wh["DuckDB warehouse · data/warehouse/ecom.duckdb"]
        B["bronze (Python)<br/>raw JSON payload + lineage<br/>_load_log · rejected_records"]
        S["silver (dbt)<br/>typed, cleaned, deduplicated<br/>latest order state · quarantine flags"]
        G["gold (dbt)<br/>star schema<br/>facts + SCD dimensions"]
        R["gold reports (dbt)<br/>daily sales · categories<br/>cohorts · data quality"]
    end

    PNG["docs/images/*.png"]
    DAG{{"Dagster<br/>assets · asset checks<br/>schedule · sensor"}}

    OS --> L
    CRM --> L
    CAT --> L
    L -->|"exactly once<br/>per file"| B
    B -->|"incremental<br/>load-id watermark"| S
    S --> G --> R -->|matplotlib| PNG
    DAG -.-> B
    DAG -.-> S
    DAG -.-> G
    DAG -.-> R
    DAG -.-> PNG
```

The gold star schema (`gold.*`):

```mermaid
erDiagram
    dim_date ||--o{ fact_orders : order_date_key
    dim_customers ||--o{ fact_orders : customer_sk
    dim_date ||--o{ fact_order_lines : order_date_key
    dim_customers ||--o{ fact_order_lines : customer_sk
    dim_products ||--o{ fact_order_lines : product_sk
    fact_orders ||--o{ fact_order_lines : order_id

    fact_orders {
        bigint order_id PK
        int order_date_key FK
        varchar customer_sk FK
        varchar order_status
        int line_count
        decimal net_merchandise_amount
        decimal order_total
        bool is_revenue
    }
    fact_order_lines {
        varchar order_line_key PK
        bigint order_id
        varchar customer_sk FK
        varchar product_sk FK
        int quantity
        decimal unit_price
        decimal net_amount
        decimal cost_amount
    }
    dim_customers {
        varchar customer_sk PK
        bigint customer_id
        varchar tier
        varchar city
        timestamp valid_from
        timestamp valid_to
        bool is_current
    }
    dim_products {
        varchar product_sk PK
        bigint product_id
        varchar category
        varchar brand
        decimal list_price
    }
    dim_date {
        int date_key PK
        date date_day
        varchar year_month
        bool is_double_day_sale
    }
```

## Run it

Requirements: Python ≥ 3.11, `make`, about 2.5 GB free disk (≈1 GB virtualenv,
≈0.9 GB generated data and warehouse). Tested on Linux with Python 3.12.

```bash
make all          # venv + pinned deps, 1M-order demo, then every test
```

`make all` creates `.venv` from `requirements.txt` (fully pinned), then runs
`ecom demo`, which

1. generates 1,000,000 orders (366 daily batches) into `data/landing`,
2. runs the Dagster job once to back-fill everything up to 2024-12-24,
3. runs the job once per day for 2024-12-25 … 2024-12-31 (incremental),
4. writes `docs/benchmark.json` and the PNG charts in `docs/images`,

and finally runs the full pytest suite. From a fresh clone on the VM used for
the numbers below, `make all` finished in 5 min 52 s, dependency installation
and the 29 tests included. Other entry points:

```bash
make help                       # list targets
make test-fast                  # unit tests only (~15 s)
make ci                         # what CI runs: 20k-order sample + all tests
make ui                         # Dagster UI on http://localhost:3000
make docs                       # dbt docs + lineage graph on http://localhost:8080
make clean                      # remove data, warehouse, dbt and Dagster artifacts
.venv/bin/ecom generate --orders 50000
.venv/bin/ecom run --as-of 2024-06-30      # load batches up to a day
.venv/bin/ecom run --full-refresh          # rebuild incremental models
```

The warehouse is a single file that any DuckDB client can open, e.g.:

```bash
.venv/bin/python -c "import duckdb; print(duckdb.connect('data/warehouse/ecom.duckdb', read_only=True).sql('from gold.rpt_daily_sales limit 5'))"
```

## The data and its defects

`src/ecom/generator` is a vectorised NumPy generator. The same seed produces
byte-identical files (gzip timestamps are zeroed); a test enforces this. The
demand model has weekly seasonality, a growth trend, Lunar New Year, the
"double-day" sales (9.9, 10.10, 11.11, 12.12) and Black Friday. Customers have
heavy/light buying propensity, an engagement curve that decays with tenure and
a churn lifetime, which produces the retention curve above. The generator also
writes `_generator_manifest.json` with the ground truth (e.g. final status of
every order) that the end-to-end tests compare against.

Injected defects and how the pipeline handles them — counts from
`gold.rpt_data_quality` for the 1M run:

| Feed | Defect | Records | Handling |
|---|---|---:|---|
| orders | Truncated / invalid JSON lines | 421 | kept in `bronze.rejected_records`, excluded downstream |
| orders | Exact duplicates (at-least-once delivery, re-deliveries) | 27,761 | deduplicated in silver |
| orders | Superseded versions (status changes) | 1,032,708 | latest version per order kept (CDC merge) |
| orders | Late-arriving records (1–7 days) | 70,620 | merged by load-id watermark, not event time |
| orders | `dd/mm/yyyy` instead of ISO-8601 timestamps | 10,255 | parsed with fallback format |
| orders | Inconsistent status / payment casing | 81,389 | normalized |
| orders | Missing `customer_id` | 4,970 | linked to the unknown customer member |
| orders | `customer_id` unknown to the CRM | 951 | linked to the unknown customer member |
| orders | Missing payment method | 3,016 | set to `unknown` |
| order lines | Quantity sent as text (`"2"`) | 17,395 | cast to integer |
| order lines | Missing unit price | 3,500 | quarantined (flagged, excluded from facts) |
| order lines | Zero / negative quantity | 1,787 | quarantined (flagged, excluded from facts) |
| order lines | `product_id` unknown to the catalogue | 1,698 | linked to the unknown product member |
| customers | Exact duplicates | 2,243 | deduplicated in silver |
| customers | Upper-case / padded e-mail | 4,158 | normalized |
| customers | Lower-case country code | 4,579 | normalized |
| customers | Missing e-mail | 2,030 | kept, `is_email_valid = false` |
| customers | Record arrives after the customer's first orders | 1,169 | facts re-linked on a later run |
| customers | Re-sent records without any change | 1,853 | collapsed, no new SCD2 version |
| products | Non-canonical category spelling | 158 | mapped through a dbt seed |
| products | Missing brand | 48 | set to `Unknown` |
| products | Schema drift: `weight_grams` added in July | 4,767 rows without it | `NULL`; dimension keeps the latest non-null value |

## Layers in detail

**Landing.** `feed/batch_date=YYYY-MM-DD/` folders. A batch is only picked up
once its `_SUCCESS` marker exists, so half-written batches are never read.

**Bronze (Python, `src/ecom/bronze.py`).** Every record is stored untouched as
a JSON `payload` plus lineage: `_load_id`, `_batch_date`, `_source_file`,
`_line_number`, `_loaded_at`. All files of one batch date are inserted in one
transaction together with their rows in `bronze._load_log`, so a batch is
loaded completely or not at all, and re-running the loader is a no-op. Files
are fingerprinted (SHA-256); a landing file that changes after it was loaded is
an error, not a silent reload. Lines that are not valid JSON go to
`bronze.rejected_records` with the raw text.

**Silver (dbt, `dbt/models/silver`).**
- `stg_orders` (incremental) — one row per order holding its latest state,
  typed and normalized.
- `stg_order_lines` (incremental) — unnested line items of that latest
  version, with amounts and a `rejection_reason` (quarantine by flag).
- `stg_customers`, `stg_products` (tables) — cleaned version histories;
  categories mapped through the `product_categories` seed.

**Gold (dbt, `dbt/models/gold`).**
- `fact_orders` (order grain) and `fact_order_lines` (line grain), incremental.
- `dim_customers` — SCD type 2 with `[valid_from, valid_to)` ranges; facts
  join the version valid at order time.
- `dim_products` — SCD type 1 (latest attributes).
- `dim_date` — calendar with weekend and sale-day flags.
- Every dimension has an "unknown" member (`'-1'`), so facts never carry NULL
  foreign keys.

**Reports (dbt, `dbt/models/reports`, schema `gold`).** `rpt_daily_sales`,
`rpt_category_monthly`, `rpt_cohort_retention`, `rpt_data_quality`; declared as
a dbt exposure feeding the README charts.

## Incremental loading

The watermark is the bronze **load id**, not the event time:

```sql
-- silver/stg_orders.sql (simplified)
with new_records as (
    select * from bronze.orders_raw
    where _load_id > (select max(_load_id) from {{ this }})        -- only new loads
),
candidates as (
    select * from parsed(new_records)
    union all by name
    select * from {{ this }} where order_id in (select order_id from new_records)
)
select * from candidates
qualify row_number() over (partition by order_id
                           order by updated_at desc, _load_id, _line_number) = 1
```

- **Late data is never missed:** a record from 1 March that lands on 7 March
  has a new load id and is picked up; an event-time watermark would skip it.
- **Order-independent merge:** new versions are ranked *together with the
  stored version*, so a stale re-delivery that arrives after a newer version
  cannot overwrite it (a dbt unit test covers exactly this case).
- **delete+insert by `order_id`** in `stg_order_lines` and both facts rewrites
  all lines of every changed order, so lines can never linger.
- **Late-arriving dimensions repair themselves:** fact rows pointing at the
  unknown customer/product are re-selected on every run once the real
  dimension row exists (`assert_no_repairable_unknown_members` checks it).
- **Stable surrogate keys:** `md5(natural key, version start)`, so the small
  dimensions can be rebuilt from scratch on every run without breaking the
  foreign keys stored in the incremental facts.

**Proof:** the end-to-end test loads the sample in four incremental runs and
in one full load, then compares all 12 silver/gold tables row by row (business
columns): they are identical. At 1M orders, a `--full-refresh` run after the
seven daily increments also reproduced all 12 tables exactly.

## Testing and data quality

| Layer | What | Count |
|---|---|---:|
| dbt data tests | `unique`, `not_null`, `accepted_values`, `relationships`, custom generic tests (`expression_is_true`, `accepted_range`, `unique_combination_of_columns`, `max_share_of_rows` as a data-quality budget) and 6 singular reconciliation tests (SCD2 has no gaps/overlaps, facts reconcile with silver, order totals equal their lines, no repairable unknown members, no order lost between bronze and silver, report equals facts) | 89 |
| dbt unit tests | latest-version merge + normalization, stale re-delivery cannot win (incremental), line quarantine and amounts, SCD2 windows and no-op collapse | 4 |
| pytest unit | generator determinism, defect rates, referential sanity, schema drift; bronze idempotency, ordering, incomplete batches, immutability, rollback, CSV rejects; charts; Dagster definitions and sensor | 23 |
| pytest end-to-end | full Dagster runs on a 4k-order sample: incremental = full load (12 tables), warehouse = generator ground truth, re-run without data changes nothing, full refresh = incremental state, charts rendered | 6 |

dbt tests also run inside Dagster as **asset checks**, and `dbt build` stops
downstream models when a test fails. The custom tests are written in-repo
because dbt packages come from dbt Hub, not PyPI.

**CI** (`.github/workflows/ci.yml`, GitHub Actions): job 1 runs ruff and the
unit tests; job 2 runs the real pipeline on 20,000 orders (generate, back-fill,
three daily runs, all dbt tests) and the end-to-end tests, then uploads the
charts, benchmark and dbt results as an artifact. On the first push the jobs
took 1 min 18 s and 3 min 41 s.

## Orchestration

`src/ecom/definitions.py` is a Dagster code location
(`make ui` → <http://localhost:3000>):

- **Assets:** `landing/*` (external) → `bronze/*` (one multi-asset, with an
  asset check on the share of unparseable lines) → every dbt seed/model as an
  asset keyed `<schema>/<model>` (via `dagster-dbt`) → `reports/readme_charts`.
- **Job** `ecom_pipeline` with run config `as_of` (simulate a given day) and
  `full_refresh`.
- **Schedule** `daily_after_extracts` (06:30 Asia/Ho_Chi_Minh) and **sensor**
  `new_batch_sensor` (fires once per new complete batch, using a cursor, never
  touching the database) — both off by default.
- `dagster_home/dagster.yaml`: at most one concurrent run (DuckDB has a single
  writer) and telemetry off. dbt's anonymous usage stats are off as well.

The CLI (`ecom run`, `ecom demo`) and the tests execute the same job
in-process.

## Measured performance

From `docs/benchmark.json`, written by `make all` / `ecom demo` on a 4 vCPU,
16 GB RAM Linux VM (Python 3.12.3, DuckDB 2.0.1, dbt-core 1.12.8,
Dagster 1.13.33):

| Step | Result |
|---|---|
| Generate 1M orders, 1,751,185 lines, 200,000 customers, 5,000 products | 11.1 s, 112 MB of landing files in 366 daily batches |
| Initial back-fill, 359 batches (bronze 20.9 s · dbt build 22.1 s · charts 1.4 s) | 45.3 s |
| Daily incremental run, mean of 7 (bronze 0.46 s · dbt build 12.8 s · charts 1.2 s) | 15.4 s (min 14.8 s, max 16.3 s) |
| Full refresh of all dbt models over the whole year (separate verification run) | dbt build 24.4 s |
| Warehouse after the demo | 547 MB; 2,060,200 bronze order records → 999,731 orders, 1,745,424 fact lines, 215,828 customer versions |
| Whole demo (generate + back-fill + 7 daily runs) | 2 min 49 s |

Timings vary by a few seconds between runs on the same machine; the figures
above are from the run that produced the committed charts.

A daily run touches only a few thousand orders, yet its dbt step takes ~13 s:
about 4 s is dbt start-up and project parsing (measured with a standalone
`dbt build`), and all 108 nodes - including the 93 tests and the reports that
scan whole tables - run on every build, plus Dagster processes an event for
each of them.

## Design decisions and trade-offs

1. **DuckDB as the warehouse.** Columnar, vectorised, a single file, zero
   setup — 1M orders fit comfortably on a laptop. *Trade-off:* one writer at a
   time (runs are serialized) and no multi-user serving layer; the same dbt
   models would move to a cloud warehouse with an adapter change.
2. **Python bronze loader instead of dbt sources over files.** The load must
   be transactional, idempotent and auditable per file (`_load_log`, SHA-256,
   rejected lines). That is application logic, not a SELECT.
3. **Schema-on-read bronze (JSON payload).** New or renamed source columns
   never break ingestion (the mid-year product column proves it); typing lives
   in silver. *Trade-off:* bronze is larger and every silver rebuild re-parses
   JSON.
4. **Load-id watermark rather than event time or dbt `microbatch`.** Correct
   for late and out-of-order data. *Trade-off:* each run also re-reads the
   stored version of touched orders (a cheap key lookup).
5. **delete+insert instead of MERGE.** Simple and portable for "replace every
   line of a changed order". *Trade-off:* deletes and inserts rows that may not
   have changed.
6. **Full rebuild for small tables, incremental for large ones.** Customers
   (~218k versions) and products rebuild in 1-2 seconds, which keeps SCD2
   logic declarative and trivially correct; facts and order silver (millions
   of rows) are incremental.
7. **SCD2 built from history with window functions, not dbt snapshots.**
   Snapshots record the state at run time, so several changes landing in one
   back-fill would collapse into one; history-based SCD2 keeps every change
   and is reproducible from bronze. *Trade-off:* if a customer change arrives
   *after* facts that should point to it were built, those facts keep the old
   version until the order changes again or a full refresh runs.
8. **Quarantine by flag, never impute money.** Untrustworthy lines stay in
   silver with a reason and are counted in the scorecard; inventing a unit
   price would silently change revenue.
9. **Unknown members + self-repair** instead of dropping or NULL foreign keys,
   so totals always reconcile and late dimensions fix themselves.
10. **Hash surrogate keys** (md5) instead of sequences: deterministic across
    rebuilds and environments. *Trade-off:* 32-character keys are larger than
    integers.
11. **Correctness proved by comparison.** Rather than trusting the incremental
    logic, tests compare it against a full load and against the generator's
    ground truth.
12. **Orchestration as assets.** Dagster sees lineage from landing files to
    charts and shows every dbt test as an asset check. *Trade-off:* the
    integration adds a few seconds per run.

## Project layout

```text
├── Makefile                     one-command entry points
├── requirements.txt             pinned lock file (PyPI only)
├── pyproject.toml               package, ruff and pytest config
├── src/ecom/
│   ├── generator/               synthetic upstream systems (seeded, with defects)
│   ├── bronze.py                exactly-once landing → bronze loader
│   ├── orchestration/           Dagster assets and resources
│   ├── definitions.py           Dagster code location (job, schedule, sensor)
│   ├── runner.py                in-process runs, demo and benchmark
│   ├── charts.py                PNG charts from gold reports
│   └── cli.py                   `ecom generate | run | demo | charts`
├── dbt/
│   ├── models/silver|gold|reports   SQL models + schema tests + unit tests
│   ├── tests/                   singular and custom generic tests
│   ├── macros/ seeds/           helpers, category mapping
│   └── profiles.yml             DuckDB profile (path from ECOM_DUCKDB_PATH)
├── dagster_home/dagster.yaml    local Dagster instance settings
├── tests/                       pytest: unit + end-to-end
└── docs/                        charts and benchmark.json
```

## Limitations and next steps

- Late SCD2 changes do not re-key facts that were already built (see trade-off
  7); a periodic `--full-refresh` or re-keying facts in the affected validity
  window would close the gap.
- Orders are in one currency (USD) and one time zone (UTC); multi-currency
  would need an FX dimension.
- `rpt_data_quality` scans bronze on every run; with years of history it should
  become incremental or partitioned by batch.
- The landing zone is a local folder; pointing it at object storage (S3/GCS
  via DuckDB's `httpfs`) would be the step towards a cloud deployment.
