{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

{#-
    Fact at order grain: header attributes + totals of the trusted (non-quarantined)
    lines. Same incremental rules as fact_order_lines.
-#}

with changed_orders as (

    select order_id
    from {{ ref('stg_orders') }}
    {% if is_incremental() %}
    where _load_id > {{ max_loaded_id() }}

    union

    select f.order_id
    from {{ this }} f
    where f.customer_sk = {{ unknown_key() }}
      and f.customer_id in (select customer_id from {{ ref('dim_customers') }})
    {% endif %}

),

orders as (

    select *
    from {{ ref('stg_orders') }}
    where order_id in (select order_id from changed_orders)

),

line_totals as (

    select
        order_id,
        count(*) filter (where rejection_reason is null)              as line_count,
        count(*) filter (where rejection_reason is not null)          as rejected_line_count,
        coalesce(sum(quantity) filter (where rejection_reason is null), 0)        as units,
        coalesce(sum(gross_amount) filter (where rejection_reason is null), 0)    as gross_amount,
        coalesce(sum(discount_amount) filter (where rejection_reason is null), 0) as discount_amount,
        coalesce(sum(net_amount) filter (where rejection_reason is null), 0)      as net_merchandise_amount
    from {{ ref('stg_order_lines') }}
    where order_id in (select order_id from changed_orders)
    group by order_id

)

select
    o.order_id,
    coalesce({{ date_key('o.order_date') }}, -1)                 as order_date_key,
    coalesce(c.customer_sk, {{ unknown_key() }})                 as customer_sk,
    o.customer_id,
    o.status                                                     as order_status,
    o.channel,
    o.payment_method,
    coalesce(t.line_count, 0)                                    as line_count,
    coalesce(t.rejected_line_count, 0)                           as rejected_line_count,
    coalesce(t.units, 0)                                         as units,
    cast(coalesce(t.gross_amount, 0) as decimal(14, 2))          as gross_amount,
    cast(coalesce(t.discount_amount, 0) as decimal(14, 2))       as discount_amount,
    cast(coalesce(t.net_merchandise_amount, 0) as decimal(14, 2)) as net_merchandise_amount,
    o.shipping_fee,
    cast(coalesce(t.net_merchandise_amount, 0) + o.shipping_fee as decimal(14, 2)) as order_total,
    o.status in ('placed', 'delivered')                          as is_revenue,
    o.status = 'cancelled'                                       as is_cancelled,
    o.status = 'returned'                                        as is_returned,
    o.is_late_arrival,
    o.order_ts,
    o.updated_at                                                 as status_updated_at,
    o._load_id
from orders o
left join line_totals t
    on t.order_id = o.order_id
left join {{ ref('dim_customers') }} c
    on c.customer_id = o.customer_id
   and o.order_ts >= c.valid_from
   and o.order_ts < c.valid_to
