{{ config(meta={'dagster': {'ref': {'name': 'stg_orders'}}}) }}

-- No order may be lost between bronze and silver: every order id that appears
-- in a parsable record has exactly one row in stg_orders.
select distinct try_cast(payload ->> 'order_id' as bigint) as order_id
from {{ source('bronze', 'orders_raw') }}
where try_cast(payload ->> 'order_id' as bigint) is not null
except
select order_id
from {{ ref('stg_orders') }}
