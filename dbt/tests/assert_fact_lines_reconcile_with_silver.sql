{{ config(meta={'dagster': {'ref': {'name': 'fact_order_lines'}}}) }}

-- Every trusted silver line is in the fact exactly once, with the same amount.
with silver as (
    select count(*) as line_count, sum(net_amount) as net_amount
    from {{ ref('stg_order_lines') }}
    where rejection_reason is null
),
fact as (
    select count(*) as line_count, sum(net_amount) as net_amount
    from {{ ref('fact_order_lines') }}
)
select *
from silver, fact
where silver.line_count <> fact.line_count
   or silver.net_amount <> fact.net_amount
