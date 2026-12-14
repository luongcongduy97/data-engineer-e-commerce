{#-
    Product dimension, SCD type 1: the latest version of every product.

    Facts store prices themselves (unit price on the order line), so overwriting
    the list price here does not rewrite history. weight_grams keeps the latest
    non-null value because older extracts did not have that column.
-#}

with latest as (

    select
        *,
        last_value(weight_grams ignore nulls) over (
            partition by product_id order by updated_at
            rows between unbounded preceding and unbounded following
        ) as latest_weight_grams
    from {{ ref('stg_products') }}
    qualify row_number() over (partition by product_id order by updated_at desc, _load_id desc) = 1

)

select
    {{ surrogate_key(['product_id']) }}     as product_sk,
    product_id,
    product_name,
    category,
    department,
    coalesce(brand, 'Unknown')              as brand,
    list_price,
    unit_cost,
    latest_weight_grams                     as weight_grams,
    launched_at,
    updated_at                              as last_updated_at
from latest

union all

select
    {{ unknown_key() }}, null, 'Unknown', 'Unknown', 'Unknown', 'Unknown',
    null, null, null, null, null
