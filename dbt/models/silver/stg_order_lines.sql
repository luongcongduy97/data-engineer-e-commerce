{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

{#-
    One row per line item of the latest version of each order.

    Lines are never silently dropped: a line that cannot be trusted keeps its row
    and gets a rejection_reason (quarantine by flag). Facts only use lines where
    rejection_reason is null; the data-quality report counts the rest.

    Monetary values are never imputed: a line without a unit price is quarantined.
    unique_key=order_id + delete+insert replaces ALL lines of every order that
    changed in this run, so lines removed from a newer version cannot linger.
-#}

with orders as (

    select order_id, items, _load_id
    from {{ ref('stg_orders') }}
    {% if is_incremental() %}
    where _load_id > {{ max_loaded_id() }}
    {% endif %}

),

lines as (

    select
        o.order_id,
        o._load_id,
        line ->> 'line_number'   as line_number_raw,
        line ->> 'product_id'    as product_id_raw,
        line ->> 'quantity'      as quantity_raw,
        line ->> 'unit_price'    as unit_price_raw,
        line ->> 'discount_pct'  as discount_pct_raw,
        json_type(line -> 'quantity') = 'VARCHAR' as quantity_sent_as_text
    from orders o,
         unnest(cast(o.items as json[])) as t(line)

),

typed as (

    select
        order_id,
        try_cast(line_number_raw as integer)            as line_number,
        try_cast(product_id_raw as bigint)              as product_id,
        try_cast(quantity_raw as integer)               as quantity,
        try_cast(unit_price_raw as decimal(10, 2))      as unit_price,
        coalesce(try_cast(discount_pct_raw as decimal(5, 2)), 0) as discount_pct,
        quantity_sent_as_text,
        _load_id
    from lines

)

select
    order_id,
    line_number,
    product_id,
    quantity,
    unit_price,
    discount_pct,
    cast(quantity * unit_price as decimal(12, 2))                                as gross_amount,
    cast(round(quantity * unit_price * discount_pct / 100, 2) as decimal(12, 2)) as discount_amount,
    cast(quantity * unit_price - round(quantity * unit_price * discount_pct / 100, 2)
         as decimal(12, 2))                                                      as net_amount,
    case
        when line_number is null then 'missing_line_number'
        when product_id is null then 'missing_product_id'
        when quantity is null then 'invalid_quantity'
        when quantity <= 0 then 'non_positive_quantity'
        when unit_price is null then 'missing_unit_price'
        when unit_price < 0 then 'negative_unit_price'
        when discount_pct not between 0 and 100 then 'invalid_discount'
    end                                                                          as rejection_reason,
    quantity_sent_as_text,
    _load_id
from typed
