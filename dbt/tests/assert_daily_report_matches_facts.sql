{{ config(meta={'dagster': {'ref': {'name': 'rpt_daily_sales'}}}) }}

-- The daily report must add up to the fact table.
with report as (
    select sum(orders) as orders, sum(net_revenue) as net_revenue
    from {{ ref('rpt_daily_sales') }}
),
fact as (
    select count(*) as orders,
           sum(net_merchandise_amount) filter (where is_revenue) as net_revenue
    from {{ ref('fact_orders') }}
)
select *
from report, fact
where report.orders <> fact.orders
   or report.net_revenue <> fact.net_revenue
