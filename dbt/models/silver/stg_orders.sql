{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

{#-
    One row per order holding the LATEST known state of the order document.

    The feed behaves like change-data-capture: each status change re-sends the full
    document, and documents can arrive late, twice, or out of order. The winning
    version is the one with the greatest updated_at; among identical copies of that
    version the first one that arrived wins, so re-deliveries change nothing.

    Incremental runs only parse bronze rows with a higher _load_id than any row
    already stored, then re-rank them TOGETHER with the stored version of the same
    orders. That makes the merge order-independent: a stale re-delivery that
    arrives after a newer version can never overwrite it.
-#}

with new_records as (

    select payload, _load_id, _batch_date, _source_file, _line_number
    from {{ source('bronze', 'orders_raw') }}
    {% if is_incremental() %}
    where _load_id > {{ max_loaded_id() }}
    {% endif %}

),

parsed as (

    select
        try_cast(payload ->> 'order_id' as bigint)               as order_id,
        try_cast(payload ->> 'customer_id' as bigint)            as customer_id,
        {{ parse_timestamp("payload ->> 'order_ts'") }}          as order_ts,
        lower({{ json_text('status') }})                         as status,
        coalesce(lower({{ json_text('payment_method') }}), 'unknown') as payment_method,
        coalesce(lower({{ json_text('channel') }}), 'unknown')   as channel,
        coalesce(try_cast(payload ->> 'shipping_fee' as decimal(10, 2)), 0) as shipping_fee,
        coalesce(upper({{ json_text('currency') }}), 'USD')      as currency,
        {{ parse_timestamp("payload ->> 'updated_at'") }}        as updated_at,
        payload -> 'items'                                       as items,
        _load_id,
        _batch_date,
        _source_file,
        _line_number
    from new_records

),

candidates as (

    select * from parsed
    {% if is_incremental() %}
    union all by name
    select
        order_id, customer_id, order_ts, status, payment_method, channel, shipping_fee,
        currency, updated_at, items, _load_id, _batch_date, _source_file, _line_number
    from {{ this }}
    where order_id in (select order_id from parsed)
    {% endif %}

),

latest as (

    select *
    from candidates
    where order_id is not null
    qualify row_number() over (
        partition by order_id
        order by updated_at desc nulls last, _load_id, _line_number
    ) = 1

)

select
    order_id,
    customer_id,
    order_ts,
    cast(order_ts as date)                    as order_date,
    status,
    payment_method,
    channel,
    shipping_fee,
    currency,
    updated_at,
    items,
    _batch_date > cast(updated_at as date)    as is_late_arrival,
    _load_id,
    _batch_date,
    _source_file,
    _line_number
from latest
