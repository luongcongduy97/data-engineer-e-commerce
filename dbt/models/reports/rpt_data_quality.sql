{#-
    Data-quality scorecard: every known defect class, how many records it hit,
    and what the pipeline does about it. Rebuilt on each run from bronze + silver.
-#}

with orders_raw as (

    select
        payload,
        md5(payload::varchar)                   as record_hash,
        payload ->> 'order_id'                  as order_id,
        payload ->> 'order_ts'                  as order_ts,
        payload ->> 'status'                    as status,
        payload ->> 'payment_method'            as payment_method,
        {{ parse_timestamp("payload ->> 'updated_at'") }} as updated_at,
        _batch_date
    from {{ source('bronze', 'orders_raw') }}

),

orders_rejected as (

    select count(*) as n
    from {{ source('bronze', 'rejected_records') }}
    where feed = 'orders'

),

order_checks as (

    select
        count(*)                                                       as total,
        count(*) - count(distinct record_hash)                         as exact_duplicates,
        count(distinct record_hash) - count(distinct order_id)         as superseded_versions,
        count(*) filter (where _batch_date > cast(updated_at as date)) as late_records,
        count(*) filter (where order_ts not like '____-__-__T__:__:__') as non_iso_timestamps,
        count(*) filter (where status <> lower(trim(status))
                            or payment_method <> lower(trim(payment_method))) as inconsistent_casing
    from orders_raw

),

silver_orders as (

    select
        count(*)                                                         as total,
        count(*) filter (where customer_id is null)                      as missing_customer,
        count(*) filter (where customer_id is not null
                           and customer_id not in (select customer_id from {{ ref('stg_customers') }}))
                                                                         as orphan_customer,
        count(*) filter (where payment_method = 'unknown')               as missing_payment
    from {{ ref('stg_orders') }}

),

lines as (

    select
        l.*,
        l.rejection_reason is null
            and l.product_id not in (select product_id from {{ ref('stg_products') }}) as is_orphan_product
    from {{ ref('stg_order_lines') }} l

),

customers_raw as (

    select
        md5(payload::varchar)                       as record_hash,
        payload ->> 'email'                         as email,
        payload ->> 'country_code'                  as country_code
    from {{ source('bronze', 'customers_raw') }}

),

customer_first_arrival as (

    select customer_id, min(_batch_date) as first_batch, min(signup_ts) as signup_ts
    from {{ ref('stg_customers') }}
    group by customer_id

),

products_raw as (

    select
        payload ->> 'category'      as category,
        payload ->> 'brand'         as brand,
        json_exists(payload, '$.weight_grams') as has_weight
    from {{ source('bronze', 'products_raw') }}

),

checks as (

    -- orders feed -------------------------------------------------------------
    select 'orders' as feed, 'Truncated / invalid JSON lines' as check_name,
           (select n from orders_rejected) as affected_records,
           (select total from order_checks) + (select n from orders_rejected) as total_records,
           'kept in bronze.rejected_records, excluded downstream' as handling
    union all
    select 'orders', 'Exact duplicate records (at-least-once delivery)',
           exact_duplicates, total, 'deduplicated in silver' from order_checks
    union all
    select 'orders', 'Superseded order versions (status changes)',
           superseded_versions, total, 'latest version per order kept (CDC merge)' from order_checks
    union all
    select 'orders', 'Late-arriving records (batch day > event day)',
           late_records, total, 'merged by load-id watermark, not by event time' from order_checks
    union all
    select 'orders', 'Non ISO-8601 order timestamps',
           non_iso_timestamps, total, 'parsed with fallback format' from order_checks
    union all
    select 'orders', 'Inconsistent status / payment casing',
           inconsistent_casing, total, 'normalized to lower case' from order_checks
    union all
    select 'orders', 'Orders without customer_id',
           missing_customer, total, 'linked to unknown customer member' from silver_orders
    union all
    select 'orders', 'Orders with customer_id unknown to CRM',
           orphan_customer, total, 'linked to unknown customer member' from silver_orders
    union all
    select 'orders', 'Orders without payment method',
           missing_payment, total, 'set to ''unknown''' from silver_orders

    -- order lines -------------------------------------------------------------
    union all
    select 'order_lines', 'Quarantined line: ' || replace(rejection_reason, '_', ' '),
           count(*), (select count(*) from lines), 'excluded from facts (kept in silver)'
    from lines
    where rejection_reason is not null
    group by rejection_reason
    union all
    select 'order_lines', 'Quantity sent as text',
           count(*) filter (where quantity_sent_as_text), count(*), 'cast to integer'
    from lines
    union all
    select 'order_lines', 'Lines with product_id unknown to catalogue',
           count(*) filter (where is_orphan_product), count(*), 'linked to unknown product member'
    from lines

    -- customers feed ----------------------------------------------------------
    union all
    select 'customers', 'Exact duplicate records',
           count(*) - count(distinct record_hash), count(*), 'deduplicated in silver'
    from customers_raw
    union all
    select 'customers', 'Missing email',
           count(*) filter (where email is null or trim(email) = ''), count(*), 'kept, is_email_valid = false'
    from customers_raw
    union all
    select 'customers', 'Email with upper case / padding',
           count(*) filter (where email <> lower(trim(email))), count(*), 'normalized'
    from customers_raw
    union all
    select 'customers', 'Lower-case country code',
           count(*) filter (where country_code <> upper(country_code)), count(*), 'normalized'
    from customers_raw
    union all
    select 'customers', 'Customer record arrived after first order window',
           count(*) filter (where first_batch > cast(signup_ts as date)
                              and signup_ts >= (select min(order_ts) from {{ ref('stg_orders') }})),
           count(*), 'facts re-linked when the record arrives'
    from customer_first_arrival
    union all
    select 'customers', 'Re-sent records without changes',
           (select count(*) from {{ ref('stg_customers') }})
             - (select count(*) from {{ ref('dim_customers') }} where customer_id is not null),
           (select count(*) from {{ ref('stg_customers') }}), 'collapsed, no new SCD2 version'

    -- products feed -----------------------------------------------------------
    union all
    select 'products', 'Non-canonical category spelling',
           count(*) filter (where category not in (select category_name from {{ ref('product_categories') }})),
           count(*), 'mapped through product_categories seed'
    from products_raw
    union all
    select 'products', 'Missing brand',
           count(*) filter (where brand is null or trim(brand) = ''), count(*), 'set to ''Unknown'''
    from products_raw
    union all
    select 'products', 'Records without weight_grams (column added 2024-07)',
           count(*) filter (where not has_weight), count(*), 'NULL; latest non-null value used'
    from products_raw

)

select
    feed,
    check_name,
    affected_records,
    total_records,
    round(100.0 * affected_records / nullif(total_records, 0), 3) as affected_pct,
    handling
from checks
order by feed, affected_records desc
