"""Render the README charts (PNG) from the gold reporting tables.

Style: one quiet system for every chart - thin marks, hairline solid grid, text
in neutral inks, a single accent hue unless a second series needs identity.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")  # headless rendering

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

SURFACE = "#ffffff"
INK = "#191919"
INK_SECONDARY = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
SERIES_1 = "#257de0"  # blue
SERIES_1_LIGHT = "#b6d5f8"
SERIES_2 = "#f47230"  # orange
BLUE_RAMP = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
DPI = 200

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 9,
        "text.color": INK,
        "axes.edgecolor": AXIS,
        "axes.labelcolor": INK_SECONDARY,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.titlepad": 22,
        "xtick.color": INK_SECONDARY,
        "ytick.color": INK_SECONDARY,
        "axes.facecolor": SURFACE,
        "figure.facecolor": SURFACE,
        "savefig.facecolor": SURFACE,
        "axes.spines.top": False,
        "axes.spines.right": False,
    }
)


def _money(value: float, _pos: object = None) -> str:
    if abs(value) >= 1_000_000:
        return f"${value / 1_000_000:.1f}M"
    if abs(value) >= 1_000:
        return f"${value / 1_000:.0f}K"
    return f"${value:.0f}"


def _count(value: float) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if value >= 10_000:
        return f"{value / 1_000:.1f}K"
    return f"{value:,.0f}"


def _subtitle(ax: plt.Axes, text: str) -> None:
    ax.text(0, 1.02, text, transform=ax.transAxes, color=INK_SECONDARY, fontsize=9, va="bottom")


def _grid(ax: plt.Axes, axis: str = "y") -> None:
    ax.grid(axis=axis, color=GRID, linewidth=0.8, linestyle="-")
    ax.set_axisbelow(True)
    ax.tick_params(length=0)


def _save(fig: plt.Figure, path: Path) -> Path:
    fig.savefig(path, dpi=DPI, bbox_inches="tight", pad_inches=0.25)
    plt.close(fig)
    return path


def daily_revenue(con: duckdb.DuckDBPyConnection, out: Path) -> Path:
    rows = con.execute(
        """
        select order_date, net_revenue,
               avg(net_revenue) over (order by order_date rows between 6 preceding and current row)
        from gold.rpt_daily_sales
        where order_date is not null
        order by order_date
        """
    ).fetchall()
    dates = np.array([r[0] for r in rows], dtype="datetime64[D]")
    revenue = np.array([float(r[1] or 0) for r in rows])
    rolling = np.array([float(r[2] or 0) for r in rows])

    fig, ax = plt.subplots(figsize=(10, 4.2))
    ax.plot(dates, revenue, color=SERIES_1_LIGHT, linewidth=1.2, solid_capstyle="round")
    ax.plot(dates, rolling, color=SERIES_1, linewidth=2, solid_capstyle="round")
    ax.text(dates[-1], rolling[-1], "  7-day average", color=INK, va="center", fontsize=9)
    # Label the three biggest sale days (selective direct labels).
    top = np.argsort(revenue)[-3:]
    for i in top:
        ax.plot(
            dates[i],
            revenue[i],
            "o",
            color=SERIES_1,
            markersize=5,
            markeredgecolor=SURFACE,
            markeredgewidth=1.5,
        )
        label = dates[i].astype(object).strftime("%d %b")
        ax.annotate(
            f"{label}: {_money(revenue[i])}",
            (dates[i], revenue[i]),
            xytext=(-6, 6),
            textcoords="offset points",
            ha="right",
            fontsize=8,
            color=INK,
        )
    ax.yaxis.set_major_formatter(FuncFormatter(_money))
    ax.set_ylim(bottom=0)
    ax.margins(x=0.01)
    _grid(ax)
    ax.set_title("Daily net revenue")
    _subtitle(ax, "Excludes cancelled and returned orders. Light line: daily value.")
    return _save(fig, out / "daily_revenue.png")


def category_revenue(con: duckdb.DuckDBPyConnection, out: Path) -> Path:
    rows = con.execute(
        """
        select category, sum(net_revenue) as revenue,
               (sum(net_revenue) - sum(cost)) / sum(net_revenue) as margin
        from gold.rpt_category_monthly
        where category <> 'Unknown'
        group by category
        order by revenue
        """
    ).fetchall()
    names = [r[0] for r in rows]
    revenue = np.array([float(r[1]) for r in rows])
    margin = [float(r[2]) for r in rows]

    fig, ax = plt.subplots(figsize=(10, 4.6))
    y = np.arange(len(names))
    ax.barh(y, revenue, height=0.55, color=SERIES_1)
    for i, value in enumerate(revenue):
        ax.text(value, i, f"  {_money(value)}", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(y, [f"{n}  ({m:.0%} margin)" for n, m in zip(names, margin, strict=True)])
    ax.xaxis.set_major_formatter(FuncFormatter(_money))
    ax.set_xlim(0, revenue.max() * 1.15)
    ax.spines["left"].set_visible(False)
    _grid(ax, "x")
    ax.set_title("Net revenue by category")
    _subtitle(ax, "Full year; gross margin = (net revenue - product cost) / net revenue.")
    return _save(fig, out / "category_revenue.png")


def cohort_retention(con: duckdb.DuckDBPyConnection, out: Path) -> Path:
    rows = con.execute(
        "select cohort_month, months_since_signup, retention_rate, cohort_size "
        "from gold.rpt_cohort_retention order by 1, 2"
    ).fetchall()
    cohorts = sorted({r[0] for r in rows})
    sizes = {r[0]: r[3] for r in rows}
    max_m = max(r[1] for r in rows)
    grid = np.full((len(cohorts), max_m + 1), np.nan)
    for cohort, m, rate, _ in rows:
        grid[cohorts.index(cohort), m] = float(rate)

    cmap = LinearSegmentedColormap.from_list("blue_ramp", BLUE_RAMP)
    fig, ax = plt.subplots(figsize=(10, 5.2))
    image = ax.imshow(grid, cmap=cmap, vmin=0, vmax=1, aspect="auto")
    for (i, j), value in np.ndenumerate(grid):
        if not np.isnan(value):
            color = SURFACE if value >= 0.45 else INK
            ax.text(j, i, f"{value:.0%}", ha="center", va="center", fontsize=7.5, color=color)
    ax.set_xticks(range(max_m + 1))
    ax.set_xlabel("Months since sign-up")
    ax.set_yticks(range(len(cohorts)), [f"{c}  (n={sizes[c]:,})" for c in cohorts])
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.tick_params(length=0)
    bar = fig.colorbar(
        image, ax=ax, fraction=0.03, pad=0.02, format=FuncFormatter(lambda v, _: f"{v:.0%}")
    )
    bar.outline.set_visible(False)
    bar.ax.tick_params(length=0, colors=INK_SECONDARY)
    ax.set_title("Customer retention by sign-up cohort")
    _subtitle(ax, "Share of each month's new customers with a non-cancelled order N months later.")
    return _save(fig, out / "cohort_retention.png")


def data_quality(con: duckdb.DuckDBPyConnection, out: Path) -> Path:
    rows = con.execute(
        """
        select feed, check_name, affected_records
        from gold.rpt_data_quality
        where affected_records > 0
          and check_name not like 'Superseded%'
        order by affected_records
        """
    ).fetchall()
    labels = [f"{feed}: {name}" for feed, name, _ in rows]
    counts = np.array([r[2] for r in rows], dtype=float)

    fig, ax = plt.subplots(figsize=(10, 0.32 * len(rows) + 1.4))
    y = np.arange(len(rows))
    ax.barh(y, counts, height=0.6, color=SERIES_1)
    for i, value in enumerate(counts):
        ax.text(value * 1.08, i, _count(value), va="center", fontsize=8, color=INK)
    ax.set_xscale("log")
    ax.set_xlim(left=max(0.8, counts.min() * 0.5), right=counts.max() * 4)
    ax.set_yticks(y, labels)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: _count(v)))
    ax.spines["left"].set_visible(False)
    _grid(ax, "x")
    ax.set_title("Data-quality issues detected and handled")
    _subtitle(ax, "Records affected per defect class (log scale). Source: gold.rpt_data_quality.")
    return _save(fig, out / "data_quality.png")


def render_charts(warehouse: Path, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        return [
            daily_revenue(con, out_dir),
            category_revenue(con, out_dir),
            cohort_retention(con, out_dir),
            data_quality(con, out_dir),
        ]
    finally:
        con.close()


def runtime_chart(benchmark: dict, out_dir: Path) -> Path:
    """Bronze / dbt / charts step durations: initial back-fill vs. average daily run."""
    steps = ["bronze", "dbt", "charts"]
    initial = benchmark["initial_run"]["steps"]
    daily = benchmark["daily_runs"]
    daily_avg = {s: float(np.mean([run["steps"][s] for run in daily])) for s in steps}

    fig, ax = plt.subplots(figsize=(10, 3.2))
    y = np.arange(len(steps))
    h = 0.32
    ax.barh(
        y + h / 2 + 0.02,
        [initial[s] for s in steps],
        height=h,
        color=SERIES_1,
        label=f"Initial back-fill ({benchmark['initial_run']['batches']} daily batches)",
    )
    ax.barh(
        y - h / 2 - 0.02,
        [daily_avg[s] for s in steps],
        height=h,
        color=SERIES_2,
        label=f"Incremental daily run (mean of {len(daily)})",
    )
    for i, s in enumerate(steps):
        ax.text(initial[s], i + h / 2 + 0.02, f"  {initial[s]:.1f}s", va="center", fontsize=8)
        ax.text(daily_avg[s], i - h / 2 - 0.02, f"  {daily_avg[s]:.1f}s", va="center", fontsize=8)
    ax.set_yticks(y, ["Bronze ingestion", "dbt build (models + tests)", "Charts"])
    ax.invert_yaxis()
    ax.set_xlabel("Seconds")
    ax.set_xlim(0, max(initial.values()) * 1.15)
    ax.spines["left"].set_visible(False)
    _grid(ax, "x")
    ax.legend(frameon=False, loc="lower right", fontsize=8.5)
    ax.set_title("Pipeline step duration: back-fill vs. daily increment")
    _subtitle(
        ax,
        f"Measured on {benchmark['machine']['cpus']} vCPU / "
        f"{benchmark['machine']['memory_gb']} GB RAM, {benchmark['orders']:,} orders.",
    )
    return _save(fig, out_dir / "pipeline_runtime.png")
