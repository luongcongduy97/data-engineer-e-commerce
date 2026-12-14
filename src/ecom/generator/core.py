"""Deterministic synthetic data generator for the marketplace.

The generator plays the role of the upstream systems. It writes three landing
feeds, partitioned by the day the data *arrived* (``batch_date``), the way a
source system would drop daily extracts into object storage::

    landing/
      orders/batch_date=2024-01-05/orders_2024-01-05.jsonl.gz   order documents (CDC after-images)
      customers/batch_date=2024-01-05/customers_2024-01-05.csv   new and changed customers
      products/batch_date=2024-01-05/products_2024-01-05.csv     new and changed products
      <feed>/batch_date=.../_SUCCESS                             "batch complete" marker
      _generator_manifest.json                                   config + ground truth

Every order produces one JSON document per state change (``placed`` ->
``delivered`` / ``cancelled`` -> ``returned``); each document is the full
after-image of the order including its line items.

Defects are injected on purpose (rates in :class:`DefectRates`): exact
duplicates, stale re-deliveries, late arrivals, truncated JSON lines, missing
and orphaned keys, inconsistent casing, mixed timestamp formats, numbers sent
as strings, a schema change in the product feed, and late-arriving customers.

The same seed always produces byte-identical files.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

from ecom.generator import reference as ref

DAY = 86_400
EPOCH = date(1970, 1, 1)
UNIX_EPOCH = datetime(1970, 1, 1)
HISTORY_START = date(2021, 1, 1)
# Products extract gains a column from this date on (schema drift).
PRODUCT_SCHEMA_CHANGE = date(2024, 7, 1)

# Share of traffic per hour of day (evening peak, lunch bump, quiet nights).
HOUR_WEIGHTS = np.array(
    [
        1.2,
        0.7,
        0.4,
        0.3,
        0.3,
        0.5,
        1.0,
        2.0,
        3.2,
        4.0,
        4.4,
        4.8,
        5.6,
        5.2,
        4.6,
        4.4,
        4.5,
        4.8,
        5.4,
        6.4,
        7.4,
        7.8,
        6.6,
        3.6,
    ]
)


@dataclass(frozen=True)
class DefectRates:
    """Probability of each injected data-quality problem."""

    # delivery problems (order feed)
    order_duplicate: float = 0.010  # exact copy delivered in the same batch
    order_redelivery: float = 0.005  # stale copy delivered again 2-10 days later
    late_arrival: float = 0.030  # record lands 1-7 days after it was produced
    malformed_line: float = 0.0002  # truncated JSON line
    # content problems (order feed)
    missing_customer: float = 0.005
    orphan_customer: float = 0.001  # customer_id unknown to the customer feed
    missing_payment_method: float = 0.003
    inconsistent_casing: float = 0.020  # status / payment_method casing and whitespace
    alt_timestamp_format: float = 0.005  # dd/mm/yyyy instead of ISO-8601
    orphan_product: float = 0.001
    missing_unit_price: float = 0.002
    bad_quantity: float = 0.001  # zero or negative quantity
    quantity_as_string: float = 0.010  # "2" instead of 2
    # customer feed
    customer_duplicate: float = 0.010
    customer_missing_email: float = 0.010
    customer_dirty_email: float = 0.020  # upper case / surrounding whitespace
    customer_lowercase_country: float = 0.020
    customer_late: float = 0.020  # new customer record lands 1-5 days late
    customer_noop_update: float = 0.010  # record re-sent without any change
    # product feed
    product_dirty_category: float = 0.030
    product_missing_brand: float = 0.010


@dataclass(frozen=True)
class GeneratorConfig:
    n_orders: int = 1_000_000
    start: date = date(2024, 1, 1)
    end: date = date(2024, 12, 31)
    seed: int = 42
    n_customers: int | None = None
    n_products: int | None = None
    defects: DefectRates = field(default_factory=DefectRates)

    def __post_init__(self) -> None:
        if self.n_orders < 1:
            raise ValueError("n_orders must be positive")
        if self.end < self.start:
            raise ValueError("end must not be before start")

    @property
    def customers(self) -> int:
        return self.n_customers or max(200, self.n_orders // 5)

    @property
    def products(self) -> int:
        return self.n_products or int(min(5_000, max(100, self.n_orders // 200)))

    @property
    def n_days(self) -> int:
        return (self.end - self.start).days + 1


def _epoch(d: date) -> int:
    return (d - EPOCH).days * DAY


def _day_weights(cfg: GeneratorConfig) -> np.ndarray:
    span = max(1, cfg.n_days - 1)
    weights = np.array(
        [
            ref.demand_multiplier(cfg.start + timedelta(days=i)) * (1.0 + 0.45 * i / span)
            for i in range(cfg.n_days)
        ]
    )
    return weights / weights.sum()


def _intraday_seconds(rng: np.random.Generator, n: int) -> np.ndarray:
    hours = rng.choice(24, size=n, p=HOUR_WEIGHTS / HOUR_WEIGHTS.sum())
    return hours * 3600 + rng.integers(0, 3600, size=n)


def _random_between(rng: np.random.Generator, low: np.ndarray, high: np.ndarray) -> np.ndarray:
    """Uniform integer timestamps in [low, high) element-wise (high > low required)."""
    return low + (rng.random(len(low)) * (high - low)).astype(np.int64)


def _vary_case(rng: np.random.Generator, values: np.ndarray, rate: float) -> np.ndarray:
    """Return a copy where ``rate`` of the strings get odd casing or padding."""
    out = values.astype(object).copy()
    hit = np.flatnonzero(rng.random(len(values)) < rate)
    variant = rng.integers(0, 3, size=len(hit))
    for i, v in zip(hit, variant, strict=True):
        s = out[i]
        if s is None:
            continue
        out[i] = s.upper() if v == 0 else (s.title() if v == 1 else f" {s} ")
    return out


# --------------------------------------------------------------------------- products


def _make_products(rng: np.random.Generator, cfg: GeneratorConfig) -> dict[str, np.ndarray]:
    n = cfg.products
    cats = ref.CATEGORIES
    shares = np.array([c.share for c in cats])
    cat = rng.choice(len(cats), size=n, p=shares / shares.sum())
    log_median = np.array([c.log_median for c in cats])[cat]
    spread = np.array([c.price_spread for c in cats])[cat]
    price = np.round(np.clip(np.exp(rng.normal(log_median, spread)), 0.99, 2500.0), 2)
    margin = np.array([c.margin for c in cats])[cat] * rng.uniform(0.8, 1.2, size=n)
    cost = np.round(price * (1.0 - margin), 2)
    brand_idx = rng.integers(0, 6, size=n)
    noun_idx = rng.integers(0, 6, size=n)
    model = rng.integers(100, 1000, size=n)
    brand = np.array([cats[c].brands[b] for c, b in zip(cat, brand_idx, strict=True)], dtype=object)
    name = np.array(
        [
            f"{cats[c].brands[b]} {cats[c].nouns[k]} {m}"
            for c, b, k, m in zip(cat, brand_idx, noun_idx, model, strict=True)
        ],
        dtype=object,
    )
    weight_grams = np.round(rng.lognormal(6.0, 1.0, size=n)).astype(np.int64)

    start_s, end_s = _epoch(cfg.start), _epoch(cfg.end) + DAY
    launched_in_window = rng.random(n) < 0.15
    late_launch_limit = max(start_s + DAY, end_s - 30 * DAY)
    launched = np.where(
        launched_in_window,
        rng.integers(start_s, late_launch_limit, size=n),
        rng.integers(_epoch(HISTORY_START), start_s, size=n),
    )
    # A handful of best sellers and a long tail (Zipf-like popularity).
    ranks = rng.permutation(n) + 1
    popularity = 1.0 / ranks**0.75
    popularity /= popularity.sum()

    # Some products get a price change during the window (handled as SCD type 1).
    lo = np.maximum(launched, start_s) + DAY
    has_change = (rng.random(n) < 0.06) & (lo < end_s - DAY)
    change_ts = np.where(has_change, _random_between(rng, lo, np.full(n, end_s)), 0)
    new_price = np.round(price * rng.uniform(0.8, 1.15, size=n), 2)

    return {
        "product_id": np.arange(1, n + 1),
        "category": np.array([cats[c].name for c in cat], dtype=object),
        "brand": brand,
        "name": name,
        "price": price,
        "cost": cost,
        "weight_grams": weight_grams,
        "launched": launched,
        "popularity": popularity,
        "has_change": has_change,
        "change_ts": change_ts,
        "new_price": new_price,
    }


# --------------------------------------------------------------------------- customers


def _make_customers(
    rng: np.random.Generator, cfg: GeneratorConfig, day_weights: np.ndarray
) -> dict[str, np.ndarray]:
    n = cfg.customers
    start_s, end_s = _epoch(cfg.start), _epoch(cfg.end) + DAY
    n_existing = int(round(n * 0.7))
    existing = rng.integers(_epoch(HISTORY_START), start_s, size=n_existing)
    new_days = rng.choice(cfg.n_days, size=n - n_existing, p=day_weights)
    new = start_s + new_days * DAY + rng.integers(0, DAY, size=n - n_existing)
    signup = np.sort(np.concatenate([existing, new]))  # ids are assigned in signup order

    codes = list(ref.COUNTRIES)
    country_w = np.array([ref.COUNTRIES[c][0] for c in codes])
    country = rng.choice(len(codes), size=n, p=country_w / country_w.sum())
    n_cities = np.array([len(ref.COUNTRIES[codes[c]][1]) for c in country])
    city = (rng.random(n) * n_cities).astype(np.int64)
    tier = rng.choice(len(ref.TIERS), size=n, p=ref.TIER_WEIGHTS)
    first = rng.integers(0, len(ref.FIRST_NAMES), size=n)
    last = rng.integers(0, len(ref.LAST_NAMES), size=n)
    domain = rng.integers(0, len(ref.EMAIL_DOMAINS), size=n)
    propensity = rng.lognormal(0.0, 0.9, size=n)  # heavy vs. light buyers
    # A quarter of customers stay loyal; the rest stop buying after ~100 days on average.
    lifetime_days = np.where(rng.random(n) < 0.25, np.inf, rng.exponential(100.0, size=n))

    # New customers occasionally reach the warehouse a few days late.
    first_batch = np.where(signup < start_s, 0, (signup - start_s) // DAY)
    is_late = (signup >= start_s) & (rng.random(n) < cfg.defects.customer_late)
    first_batch = first_batch + np.where(is_late, rng.integers(1, 6, size=n), 0)

    # Real changes (tier upgrade or relocation) -> SCD type 2 versions downstream.
    lo = np.maximum(signup, start_s) + DAY
    updatable = (lo < end_s - DAY) & ~is_late
    has_update = updatable & (rng.random(n) < 0.08)
    wants_upgrade = rng.random(n) < 0.6
    can_upgrade = tier < len(ref.TIERS) - 1
    can_move = n_cities > 1
    upgrade = has_update & ((wants_upgrade & can_upgrade) | (~can_move & can_upgrade))
    move = has_update & ~upgrade & can_move
    has_update = upgrade | move
    update_ts = np.where(has_update, _random_between(rng, lo, np.full(n, end_s)), 0)
    new_tier = np.where(upgrade, tier + 1, tier)
    shift = 1 + (rng.random(n) * np.maximum(n_cities - 1, 1)).astype(np.int64)
    new_city = np.where(move, (city + shift) % n_cities, city)

    # Records re-sent by the CRM without any attribute change.
    noop = updatable & ~has_update & (rng.random(n) < cfg.defects.customer_noop_update)
    noop_ts = np.where(noop, _random_between(rng, lo, np.full(n, end_s)), 0)

    return {
        "customer_id": np.arange(1, n + 1),
        "signup": signup,
        "country": country,
        "city": city,
        "tier": tier,
        "first": first,
        "last": last,
        "domain": domain,
        "first_batch": first_batch,
        "is_late": is_late,
        "has_update": has_update,
        "update_ts": update_ts,
        "new_tier": new_tier,
        "new_city": new_city,
        "noop": noop,
        "noop_ts": noop_ts,
        "propensity": propensity,
        "lifetime_days": lifetime_days,
    }


# --------------------------------------------------------------------------- orders


def _pick_customers(
    rng: np.random.Generator, day: np.ndarray, start_s: int, customers: dict[str, np.ndarray]
) -> np.ndarray:
    """Choose the customer of every order (``day`` must be sorted).

    The chance that a customer places a given order is proportional to a personal
    propensity (heavy and light buyers) times an engagement curve that decays
    with tenure, and drops to zero once the customer churns. New customers buy
    more often and every sign-up cohort loses activity month after month.
    Only customers who had signed up by the end of that day are eligible.
    """
    signup = customers["signup"]
    propensity = customers["propensity"]
    lifetime = customers["lifetime_days"]
    picked = np.empty(len(day), dtype=np.int64)
    bounds = np.searchsorted(day, np.arange(day.max() + 2))
    for d in range(len(bounds) - 1):
        lo, hi = bounds[d], bounds[d + 1]
        if lo == hi:
            continue
        day_end = start_s + (d + 1) * DAY
        k = int(np.searchsorted(signup, day_end, side="left"))
        tenure_days = np.maximum(day_end - signup[:k], 0) / DAY
        engagement = 0.1 + 1.0 / (1.0 + tenure_days / 20.0) ** 1.3
        weights = propensity[:k] * engagement * (tenure_days < lifetime[:k])
        if not weights.any():  # everybody churned (tiny samples): fall back to uniform
            weights = np.ones(k)
        cdf = np.cumsum(weights)
        picked[lo:hi] = np.searchsorted(cdf, rng.random(hi - lo) * cdf[-1], side="right")
    return np.minimum(picked, len(signup) - 1)


def _make_orders(
    rng: np.random.Generator,
    cfg: GeneratorConfig,
    day_weights: np.ndarray,
    customers: dict[str, np.ndarray],
    products: dict[str, np.ndarray],
) -> tuple[dict[str, np.ndarray], dict[str, np.ndarray]]:
    d = cfg.defects
    n = cfg.n_orders
    start_s = _epoch(cfg.start)
    day = np.sort(rng.choice(cfg.n_days, size=n, p=day_weights))
    order_ts = start_s + day * DAY + _intraday_seconds(rng, n)
    idx = _pick_customers(rng, day, start_s, customers)
    # A customer who signs up during the day orders after signing up.
    order_ts = np.maximum(order_ts, customers["signup"][idx] + 60)
    order_ts = np.minimum(order_ts, start_s + (day + 1) * DAY - 1)
    by_time = np.argsort(order_ts, kind="stable")  # order ids follow time
    order_ts, idx = order_ts[by_time], idx[by_time]
    customer_id = customers["customer_id"][idx].astype(np.float64)
    missing_customer = rng.random(n) < d.missing_customer
    orphan_customer = ~missing_customer & (rng.random(n) < d.orphan_customer)
    customer_id[orphan_customer] = cfg.customers + rng.integers(1, 1000, size=orphan_customer.sum())
    customer_id[missing_customer] = np.nan

    channel = np.array(ref.CHANNELS, dtype=object)[
        rng.choice(len(ref.CHANNELS), size=n, p=ref.CHANNEL_WEIGHTS)
    ]
    payment = np.array(ref.PAYMENT_METHODS, dtype=object)[
        rng.choice(len(ref.PAYMENT_METHODS), size=n, p=ref.PAYMENT_WEIGHTS)
    ]
    payment[rng.random(n) < d.missing_payment_method] = None

    # ---- line items
    n_lines = 1 + np.minimum(rng.poisson(0.75, size=n), 5)
    order_idx = np.repeat(np.arange(n), n_lines)
    offsets = np.concatenate([[0], np.cumsum(n_lines)[:-1]])
    line_number = np.arange(len(order_idx)) - np.repeat(offsets, n_lines) + 1
    n_items = len(order_idx)

    pop = products["popularity"]
    product_idx = rng.choice(len(pop), size=n_items, p=pop)
    line_ts = order_ts[order_idx]
    not_launched = products["launched"][product_idx] > line_ts
    base = np.flatnonzero(products["launched"] < start_s)
    base_pop = pop[base] / pop[base].sum()
    product_idx[not_launched] = base[rng.choice(len(base), size=not_launched.sum(), p=base_pop)]

    after_change = products["has_change"][product_idx] & (
        line_ts >= products["change_ts"][product_idx]
    )
    unit_price = np.where(
        after_change, products["new_price"][product_idx], products["price"][product_idx]
    )
    quantity = rng.choice([1, 2, 3, 4, 5], size=n_items, p=[0.74, 0.17, 0.05, 0.025, 0.015])
    discount = rng.choice(
        [0, 5, 10, 15, 20, 30], size=n_items, p=[0.62, 0.12, 0.11, 0.07, 0.05, 0.03]
    )

    merch = np.bincount(
        order_idx, weights=quantity * unit_price * (1 - discount / 100), minlength=n
    )
    shipping_fee = np.where(merch >= 40, 0.0, rng.choice([1.49, 2.49, 3.49], size=n))

    product_id = products["product_id"][product_idx].copy()
    orphan_product = rng.random(n_items) < d.orphan_product
    product_id[orphan_product] = cfg.products + rng.integers(1, 500, size=orphan_product.sum())
    bad_quantity = rng.random(n_items) < d.bad_quantity
    quantity = np.where(bad_quantity, rng.choice([0, -1], size=n_items), quantity)
    missing_price = rng.random(n_items) < d.missing_unit_price
    qty_as_string = rng.random(n_items) < d.quantity_as_string

    orders = {
        "order_idx": np.arange(n),
        "order_id": np.arange(1, n + 1),
        "customer_id": customer_id,
        "order_ts": order_ts,
        "channel": channel,
        "payment_method": payment,
        "shipping_fee": shipping_fee,
    }
    items = {
        "order_idx": order_idx,
        "line_number": line_number,
        "product_id": product_id,
        "quantity": quantity,
        "unit_price": unit_price,
        "discount_pct": discount,
        "missing_price": missing_price,
        "qty_as_string": qty_as_string,
        "bad_quantity": bad_quantity,
        "orphan_product": orphan_product,
    }
    return orders, items


def _make_order_records(
    rng: np.random.Generator, cfg: GeneratorConfig, orders: dict[str, np.ndarray]
) -> dict[str, np.ndarray]:
    """Expand orders into state-change records and simulate an unreliable delivery."""
    d = cfg.defects
    n = len(orders["order_id"])
    end_s = _epoch(cfg.end) + DAY
    ts = orders["order_ts"]
    outcome = rng.choice(3, size=n, p=[0.89, 0.065, 0.045])  # delivered, cancelled, returned
    second_ts = np.where(
        outcome == 1,
        ts + (rng.uniform(0.02, 1.5, size=n) * DAY).astype(np.int64),
        ts + (rng.uniform(1.5, 6.0, size=n) * DAY).astype(np.int64),
    )
    third_ts = second_ts + (rng.uniform(4.0, 20.0, size=n) * DAY).astype(np.int64)

    idx = np.arange(n)
    has_second = second_ts < end_s
    has_third = (outcome == 2) & (third_ts < end_s)
    rec_order = np.concatenate([idx, idx[has_second], idx[has_third]])
    rec_status = np.concatenate(
        [
            np.full(n, "placed", dtype=object),
            np.where(outcome[has_second] == 1, "cancelled", "delivered").astype(object),
            np.full(has_third.sum(), "returned", dtype=object),
        ]
    )
    rec_updated = np.concatenate([ts, second_ts[has_second], third_ts[has_third]])
    n_versions = len(rec_order)

    batch = (rec_updated - _epoch(cfg.start)) // DAY
    late = rng.random(n_versions) < d.late_arrival
    batch = batch + np.where(late, rng.integers(1, 8, size=n_versions), 0)

    dup = np.flatnonzero(rng.random(n_versions) < d.order_duplicate)
    redeliver = np.flatnonzero(rng.random(n_versions) < d.order_redelivery)
    source = np.concatenate([np.arange(n_versions), dup, redeliver])
    batch = np.concatenate(
        [batch, batch[dup], batch[redeliver] + rng.integers(2, 11, size=len(redeliver))]
    )
    kind = np.concatenate(
        [
            np.zeros(n_versions, np.int8),
            np.ones(len(dup), np.int8),
            np.full(len(redeliver), 2, np.int8),
        ]
    )
    is_late = np.concatenate([late, late[dup], np.ones(len(redeliver), bool)])

    # Records scheduled after the last batch have simply not arrived yet.
    arrived = batch < cfg.n_days
    source, batch, kind, is_late = source[arrived], batch[arrived], kind[arrived], is_late[arrived]
    m = len(source)

    status = _vary_case(rng, rec_status[source], d.inconsistent_casing)
    payment = _vary_case(rng, orders["payment_method"][rec_order[source]], d.inconsistent_casing)
    alt_ts = rng.random(m) < d.alt_timestamp_format
    malformed = rng.random(m) < d.malformed_line
    shuffle = rng.permutation(m)

    return {
        "order_idx": rec_order[source],
        "version_id": source,
        "status": status,
        "payment_method": payment,
        "updated_at": rec_updated[source],
        "batch": batch,
        "kind": kind,  # 0 original, 1 duplicate, 2 stale re-delivery
        "is_late": is_late,
        "alt_ts": alt_ts,
        "malformed": malformed,
        "shuffle": shuffle,
        "n_versions": np.array([n_versions]),
    }


# --------------------------------------------------------------------------- writers


ORDER_DOC_SQL = """
with items as (
    select
        order_idx,
        to_json(list(json_object(
            'line_number', line_number,
            'product_id', product_id,
            'quantity', case when qty_as_string then to_json(quantity::varchar)
                             else to_json(quantity) end,
            'unit_price', case when missing_price then null
                               else unit_price::decimal(10, 2) end,
            'discount_pct', discount_pct
        ) order by line_number)) as items
    from items_t
    group by order_idx
)
select
    r.batch,
    r.malformed,
    json_object(
        'order_id', o.order_id,
        'customer_id', o.customer_id,
        'order_ts', case
            when r.alt_ts then strftime(epoch_ms(o.order_ts * 1000), '%d/%m/%Y %H:%M:%S')
            else strftime(epoch_ms(o.order_ts * 1000), '%Y-%m-%dT%H:%M:%S')
        end,
        'status', r.status,
        'payment_method', r.payment_method,
        'channel', o.channel,
        'shipping_fee', o.shipping_fee::decimal(10, 2),
        'currency', 'USD',
        'updated_at', strftime(epoch_ms(r.updated_at * 1000), '%Y-%m-%dT%H:%M:%S'),
        'items', i.items
    )::varchar as doc
from records_t r
join orders_t o using (order_idx)
join items i using (order_idx)
order by r.batch, r.shuffle
"""


def _batch_dir(root: Path, feed: str, batch_date: date) -> Path:
    path = root / feed / f"batch_date={batch_date.isoformat()}"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _write_gzip_lines(path: Path, lines: list[str]) -> None:
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    with (
        open(path, "wb") as raw,
        gzip.GzipFile(fileobj=raw, mode="wb", mtime=0, compresslevel=5) as gz,
    ):
        gz.write(payload)


def _write_orders(
    out: Path,
    cfg: GeneratorConfig,
    orders: dict[str, np.ndarray],
    items: dict[str, np.ndarray],
    records: dict[str, np.ndarray],
) -> None:
    con = duckdb.connect()
    con.execute("set preserve_insertion_order = true")
    con.execute("set enable_progress_bar = false")
    customer = orders["customer_id"]
    orders_t = pa.table(
        {
            "order_idx": orders["order_idx"],
            "order_id": orders["order_id"],
            "customer_id": pa.array(
                np.nan_to_num(customer, nan=0).astype(np.int64), mask=np.isnan(customer)
            ),
            "order_ts": orders["order_ts"],
            "channel": pa.array(list(orders["channel"]), pa.string()),
            "shipping_fee": orders["shipping_fee"],
        }
    )
    items_t = pa.table(
        {k: v for k, v in items.items() if k not in ("bad_quantity", "orphan_product")}
    )
    records_t = pa.table(
        {
            "order_idx": records["order_idx"],
            "status": pa.array(list(records["status"]), pa.string()),
            "payment_method": pa.array(list(records["payment_method"]), pa.string()),
            "updated_at": records["updated_at"],
            "batch": records["batch"],
            "alt_ts": records["alt_ts"],
            "malformed": records["malformed"],
            "shuffle": records["shuffle"],
        }
    )
    con.register("orders_t", orders_t)
    con.register("items_t", items_t)
    con.register("records_t", records_t)
    result = con.sql(ORDER_DOC_SQL).to_arrow_table()
    con.close()

    batches = result.column("batch").to_numpy()
    malformed = result.column("malformed").to_numpy(zero_copy_only=False)
    docs = result.column("doc").to_pylist()
    for i in np.flatnonzero(malformed):
        docs[i] = docs[i][: len(docs[i]) // 2]  # truncated in transit

    bounds = np.flatnonzero(np.diff(batches)) + 1
    starts = np.concatenate([[0], bounds])
    stops = np.concatenate([bounds, [len(batches)]])

    def write(span: tuple[int, int]) -> None:
        lo, hi = span
        batch_date = cfg.start + timedelta(days=int(batches[lo]))
        folder = _batch_dir(out, "orders", batch_date)
        _write_gzip_lines(folder / f"orders_{batch_date.isoformat()}.jsonl.gz", docs[lo:hi])
        (folder / "_SUCCESS").touch()

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(write, zip(starts.tolist(), stops.tolist(), strict=True)))


def _fmt_ts(epoch_seconds: int) -> str:
    return (UNIX_EPOCH + timedelta(seconds=int(epoch_seconds))).strftime("%Y-%m-%d %H:%M:%S")


def _write_csv_batches(
    out: Path, feed: str, cfg: GeneratorConfig, rows_by_batch: dict[int, list[dict]], header_for
) -> None:
    for batch in sorted(rows_by_batch):
        batch_date = cfg.start + timedelta(days=batch)
        header = header_for(batch_date)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=header, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows_by_batch[batch])
        folder = _batch_dir(out, feed, batch_date)
        (folder / f"{feed}_{batch_date.isoformat()}.csv").write_text(
            buf.getvalue(), encoding="utf-8"
        )
        (folder / "_SUCCESS").touch()


def _customer_rows(
    rng: np.random.Generator, cfg: GeneratorConfig, c: dict[str, np.ndarray]
) -> tuple[dict[int, list[dict]], dict[str, int]]:
    d = cfg.defects
    codes = list(ref.COUNTRIES)
    start_s = _epoch(cfg.start)
    rows: list[tuple[int, dict]] = []
    for i in range(len(c["customer_id"])):
        cid = int(c["customer_id"][i])
        first = ref.FIRST_NAMES[c["first"][i]]
        last = ref.LAST_NAMES[c["last"][i]]
        code = codes[c["country"][i]]
        cities = ref.COUNTRIES[code][1]
        base = {
            "customer_id": cid,
            "first_name": first,
            "last_name": last,
            "email": f"{first}.{last}{cid}@{ref.EMAIL_DOMAINS[c['domain'][i]]}".lower(),
            "country_code": code,
            "city": cities[c["city"][i]],
            "tier": ref.TIERS[c["tier"][i]],
            "signup_ts": _fmt_ts(c["signup"][i]),
            "updated_at": _fmt_ts(c["signup"][i]),
        }
        rows.append((int(c["first_batch"][i]), dict(base)))
        if c["has_update"][i]:
            changed = dict(base)
            changed["tier"] = ref.TIERS[c["new_tier"][i]]
            changed["city"] = cities[c["new_city"][i]]
            changed["updated_at"] = _fmt_ts(c["update_ts"][i])
            rows.append((int((c["update_ts"][i] - start_s) // DAY), changed))
        if c["noop"][i]:
            same = dict(base)
            same["updated_at"] = _fmt_ts(c["noop_ts"][i])
            rows.append((int((c["noop_ts"][i] - start_s) // DAY), same))

    # Row-level defects, then duplicates.
    n = len(rows)
    r_missing = rng.random(n) < d.customer_missing_email
    r_dirty = rng.random(n) < d.customer_dirty_email
    r_country = rng.random(n) < d.customer_lowercase_country
    r_dup = rng.random(n) < d.customer_duplicate
    by_batch: dict[int, list[dict]] = {}
    stats = {"customer_records": 0, "customer_duplicates": 0, "customer_versions": n}
    for j, (batch, row) in enumerate(rows):
        if batch >= cfg.n_days:
            stats["customer_versions"] -= 1
            continue
        is_signup_record = row["updated_at"] == row["signup_ts"]
        if r_missing[j] and is_signup_record:
            row["email"] = ""
        elif r_dirty[j]:
            row["email"] = f"  {row['email'].upper()} "
        if r_country[j]:
            row["country_code"] = row["country_code"].lower()
        by_batch.setdefault(batch, []).append(row)
        stats["customer_records"] += 1
        if r_dup[j]:
            by_batch[batch].append(dict(row))
            stats["customer_records"] += 1
            stats["customer_duplicates"] += 1
    return by_batch, stats


def _product_rows(
    rng: np.random.Generator, cfg: GeneratorConfig, p: dict[str, np.ndarray]
) -> tuple[dict[int, list[dict]], dict[str, int]]:
    d = cfg.defects
    start_s = _epoch(cfg.start)
    by_batch: dict[int, list[dict]] = {}
    n = len(p["product_id"])
    dirty = rng.random(n * 2) < d.product_dirty_category
    no_brand = rng.random(n) < d.product_missing_brand
    variants = rng.integers(0, 3, size=n * 2)
    records = 0
    for i in range(n):
        launched = int(p["launched"][i])
        base = {
            "product_id": int(p["product_id"][i]),
            "product_name": p["name"][i],
            "category": p["category"][i],
            "brand": "" if (no_brand[i] and not p["has_change"][i]) else p["brand"][i],
            "list_price": f"{p['price'][i]:.2f}",
            "unit_cost": f"{p['cost'][i]:.2f}",
            "weight_grams": int(p["weight_grams"][i]),
            "launched_at": _fmt_ts(launched),
            "updated_at": _fmt_ts(launched),
        }
        versions = [(0 if launched < start_s else (launched - start_s) // DAY, base)]
        if p["has_change"][i]:
            changed = dict(base)
            changed["list_price"] = f"{p['new_price'][i]:.2f}"
            changed["updated_at"] = _fmt_ts(p["change_ts"][i])
            versions.append(((int(p["change_ts"][i]) - start_s) // DAY, changed))
        for k, (batch, row) in enumerate(versions):
            j = i * 2 + k
            if dirty[j]:
                cat = row["category"]
                row["category"] = (cat.upper(), cat.lower(), f"{cat}  ")[variants[j]]
            by_batch.setdefault(int(batch), []).append(row)
            records += 1
    return by_batch, {"product_records": records}


def _product_header(batch_date: date) -> list[str]:
    header = [
        "product_id",
        "product_name",
        "category",
        "brand",
        "list_price",
        "unit_cost",
        "launched_at",
        "updated_at",
    ]
    if batch_date >= PRODUCT_SCHEMA_CHANGE:
        header.insert(6, "weight_grams")
    return header


CUSTOMER_HEADER = [
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "country_code",
    "city",
    "tier",
    "signup_ts",
    "updated_at",
]


# --------------------------------------------------------------------------- ground truth


def _ground_truth(
    orders: dict[str, np.ndarray], items: dict[str, np.ndarray], records: dict[str, np.ndarray]
) -> dict:
    """Facts about the delivered data that the warehouse must reproduce exactly."""
    valid = ~records["malformed"]
    order_idx = records["order_idx"][valid]
    updated = records["updated_at"][valid]
    status = np.array([s.strip().lower() for s in records["status"][valid]], dtype=object)
    # latest valid version per order
    order = np.lexsort((updated, order_idx))
    last = np.concatenate([order_idx[order][1:] != order_idx[order][:-1], [True]])
    latest_idx = order[last]
    delivered_orders = order_idx[latest_idx]
    final_status = status[latest_idx]
    statuses, counts = np.unique(final_status.astype(str), return_counts=True)

    delivered_mask = np.zeros(len(orders["order_id"]), dtype=bool)
    delivered_mask[delivered_orders] = True
    item_mask = delivered_mask[items["order_idx"]]
    rejected = item_mask & (items["bad_quantity"] | items["missing_price"])
    customer = orders["customer_id"][delivered_mask]
    return {
        "orders_delivered": int(len(delivered_orders)),
        "final_status_counts": {str(s): int(c) for s, c in zip(statuses, counts, strict=True)},
        "order_lines_delivered": int(item_mask.sum()),
        "order_lines_rejected": int(rejected.sum()),
        "order_lines_orphan_product": int((item_mask & items["orphan_product"] & ~rejected).sum()),
        "orders_missing_customer": int(np.isnan(customer).sum()),
    }


# --------------------------------------------------------------------------- entry point


def generate(cfg: GeneratorConfig, out_dir: Path, *, clean: bool = True) -> dict:
    """Generate all landing feeds into ``out_dir`` and return the manifest."""
    out_dir = Path(out_dir)
    if clean and out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(cfg.seed)
    day_weights = _day_weights(cfg)
    products = _make_products(rng, cfg)
    customers = _make_customers(rng, cfg, day_weights)
    orders, items = _make_orders(rng, cfg, day_weights, customers, products)
    records = _make_order_records(rng, cfg, orders)
    customer_batches, customer_stats = _customer_rows(rng, cfg, customers)
    product_batches, product_stats = _product_rows(rng, cfg, products)

    _write_orders(out_dir, cfg, orders, items, records)
    _write_csv_batches(out_dir, "customers", cfg, customer_batches, lambda _: CUSTOMER_HEADER)
    _write_csv_batches(out_dir, "products", cfg, product_batches, _product_header)

    kind = records["kind"]
    manifest = {
        "config": {
            **{k: v for k, v in asdict(cfg).items() if k not in ("defects", "start", "end")},
            "start": cfg.start.isoformat(),
            "end": cfg.end.isoformat(),
            "n_customers": cfg.customers,
            "n_products": cfg.products,
            "defects": asdict(cfg.defects),
        },
        "counts": {
            "orders": cfg.n_orders,
            "order_lines": int(len(items["order_idx"])),
            "order_versions": int(records["n_versions"][0]),
            "order_records_delivered": int(len(kind)),
            "order_duplicates": int((kind == 1).sum()),
            "order_redeliveries": int((kind == 2).sum()),
            "order_late_records": int(records["is_late"].sum()),
            "order_malformed_lines": int(records["malformed"].sum()),
            "customers": cfg.customers,
            "customers_late": int(customers["is_late"].sum()),
            "customer_updates": int(customers["has_update"].sum()),
            "customer_noop_updates": int(customers["noop"].sum()),
            "products": cfg.products,
            "product_price_changes": int(products["has_change"].sum()),
            **customer_stats,
            **product_stats,
        },
        "ground_truth": _ground_truth(orders, items, records),
    }
    (out_dir / "_generator_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest
