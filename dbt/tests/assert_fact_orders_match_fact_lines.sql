{{ config(meta={'dagster': {'ref': {'name': 'fact_orders'}}}) }}

-- Order totals must equal the sum of their lines (both facts are incremental,
-- so this catches one being refreshed without the other).
with line_totals as (
    select order_id, count(*) as line_count, sum(net_amount) as net_amount
    from {{ ref('fact_order_lines') }}
    group by order_id
)
select o.order_id, o.line_count, l.line_count, o.net_merchandise_amount, l.net_amount
from {{ ref('fact_orders') }} o
full outer join line_totals l using (order_id)
where coalesce(o.line_count, -1) <> coalesce(l.line_count, 0)
   or coalesce(o.net_merchandise_amount, -1) <> coalesce(l.net_amount, 0)
