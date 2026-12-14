{{ config(meta={'dagster': {'ref': {'name': 'fact_orders'}}}) }}

-- A fact row may point at the "unknown" member only while the dimension really
-- lacks the key. Once the customer/product arrives, the incremental run must
-- re-link it (late-arriving dimension repair).
select 'fact_orders' as fact, order_id, customer_id as natural_key
from {{ ref('fact_orders') }}
where customer_sk = {{ unknown_key() }}
  and customer_id in (select customer_id from {{ ref('dim_customers') }})

union all

select 'fact_order_lines', order_id, customer_id
from {{ ref('fact_order_lines') }}
where customer_sk = {{ unknown_key() }}
  and customer_id in (select customer_id from {{ ref('dim_customers') }})

union all

select 'fact_order_lines', order_id, product_id
from {{ ref('fact_order_lines') }}
where product_sk = {{ unknown_key() }}
  and product_id in (select product_id from {{ ref('dim_products') }})
