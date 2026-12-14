{#-
    Product version history: one row per (product_id, updated_at).

    Category names arrive with inconsistent casing and whitespace; they are mapped
    to canonical names through the product_categories seed. weight_grams only
    exists in extracts from July 2024 on (schema drift); older records have NULL.
-#}

with parsed as (

    select
        try_cast(payload ->> 'product_id' as bigint)       as product_id,
        {{ json_text('product_name') }}                     as product_name,
        lower(regexp_replace(trim(payload ->> 'category'), '\s+', ' ', 'g')) as category_key,
        {{ json_text('brand') }}                            as brand,
        try_cast(payload ->> 'list_price' as decimal(10, 2)) as list_price,
        try_cast(payload ->> 'unit_cost' as decimal(10, 2))  as unit_cost,
        try_cast(payload ->> 'weight_grams' as integer)     as weight_grams,
        {{ parse_timestamp("payload ->> 'launched_at'") }}  as launched_at,
        {{ parse_timestamp("payload ->> 'updated_at'") }}   as updated_at,
        _load_id,
        _batch_date,
        _line_number
    from {{ source('bronze', 'products_raw') }}

)

select
    p.product_id,
    p.product_name,
    coalesce(c.category_name, 'Unknown')   as category,
    coalesce(c.department, 'Unknown')      as department,
    p.brand,
    p.list_price,
    p.unit_cost,
    p.weight_grams,
    p.launched_at,
    p.updated_at,
    p._load_id,
    p._batch_date
from parsed p
left join {{ ref('product_categories') }} c
    on c.category_key = p.category_key
where p.product_id is not null
  and p.updated_at is not null
qualify row_number() over (
    partition by p.product_id, p.updated_at
    order by p._load_id, p._line_number
) = 1
