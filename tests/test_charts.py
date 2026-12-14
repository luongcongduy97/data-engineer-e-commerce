from __future__ import annotations

from pathlib import Path

import duckdb

from ecom.charts import render_charts, runtime_chart


def _toy_warehouse(path: Path) -> None:
    con = duckdb.connect(str(path))
    con.execute("create schema gold")
    con.execute(
        """
        create table gold.rpt_daily_sales as
        select date '2024-01-01' + i::int as order_date, 1000.0 + 10 * i as net_revenue
        from range(60) t(i)
        """
    )
    con.execute(
        """
        create table gold.rpt_category_monthly as
        select * from (values
            ('2024-01', 'Books', 100.0, 70.0),
            ('2024-01', 'Beauty', 300.0, 120.0)
        ) t(year_month, category, net_revenue, cost)
        """
    )
    con.execute(
        """
        create table gold.rpt_cohort_retention as
        select * from (values
            ('2024-01', 0, 0.5, 100),
            ('2024-01', 1, 0.4, 100),
            ('2024-02', 0, 0.6, 80)
        ) t(cohort_month, months_since_signup, retention_rate, cohort_size)
        """
    )
    con.execute(
        """
        create table gold.rpt_data_quality as
        select * from (values
            ('orders', 'Exact duplicate records', 12),
            ('customers', 'Missing email', 3)
        ) t(feed, check_name, affected_records)
        """
    )
    con.close()


def test_render_charts_writes_pngs(tmp_path):
    db = tmp_path / "toy.duckdb"
    _toy_warehouse(db)
    paths = render_charts(db, tmp_path / "images")
    assert [p.name for p in paths] == [
        "daily_revenue.png",
        "category_revenue.png",
        "cohort_retention.png",
        "data_quality.png",
    ]
    for p in paths:
        assert p.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_runtime_chart(tmp_path):
    bench = {
        "orders": 1000,
        "machine": {"cpus": 4, "memory_gb": 16},
        "initial_run": {"batches": 3, "steps": {"bronze": 1.0, "dbt": 5.0, "charts": 1.0}},
        "daily_runs": [{"steps": {"bronze": 0.1, "dbt": 3.0, "charts": 1.0}}],
    }
    path = runtime_chart(bench, tmp_path)
    assert path.exists() and path.stat().st_size > 0
