{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

{#-
    Fact at order-line grain (current state of each order).

    Rows to (re)build on an incremental run:
      1. lines of orders whose latest version is newer than anything loaded here
         (new orders, status changes, late arrivals), and
      2. lines that were linked to the "unknown" customer/product member while the
         real dimension row now exists (late-arriving dimension repair).
    delete+insert on order_id rewrites all lines of those orders.

    The customer version is chosen as of the order timestamp (SCD2 point-in-time
    join); unknown or missing keys point at the unknown member, never NULL.
-#}

with changed_orders as (

    select order_id
    from {{ ref('stg_order_lines') }}
    {% if is_incremental() %}
    where _load_id > {{ max_loaded_id() }}

    union

    select f.order_id
    from {{ this }} f
    where (f.customer_sk = {{ unknown_key() }}
           and f.customer_id in (select customer_id from {{ ref('dim_customers') }}))
       or (f.product_sk = {{ unknown_key() }}
           and f.product_id in (select product_id from {{ ref('dim_products') }}))
    {% endif %}

),

lines as (

    select *
    from {{ ref('stg_order_lines') }}
    where rejection_reason is null
      and order_id in (select order_id from changed_orders)

),

orders as (

    select *
    from {{ ref('stg_orders') }}
    where order_id in (select order_id from changed_orders)

)

select
    {{ surrogate_key(['l.order_id', 'l.line_number']) }}       as order_line_key,
    l.order_id,
    l.line_number,
    coalesce({{ date_key('o.order_date') }}, -1)                as order_date_key,
    coalesce(c.customer_sk, {{ unknown_key() }})                as customer_sk,
    coalesce(p.product_sk, {{ unknown_key() }})                 as product_sk,
    o.customer_id,
    l.product_id,
    o.status                                                    as order_status,
    o.channel,
    o.payment_method,
    l.quantity,
    l.unit_price,
    l.discount_pct,
    l.gross_amount,
    l.discount_amount,
    l.net_amount,
    cast(l.quantity * p.unit_cost as decimal(12, 2))            as cost_amount,
    o.status in ('placed', 'delivered')                         as is_revenue,
    o.order_ts,
    o.updated_at                                                as status_updated_at,
    l._load_id
from lines l
join orders o
    on o.order_id = l.order_id
left join {{ ref('dim_customers') }} c
    on c.customer_id = o.customer_id
   and o.order_ts >= c.valid_from
   and o.order_ts < c.valid_to
left join {{ ref('dim_products') }} p
    on p.product_id = l.product_id
