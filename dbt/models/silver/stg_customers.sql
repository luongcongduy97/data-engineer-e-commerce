{#-
    Customer version history: one row per (customer_id, updated_at).

    The CRM extract sends a full record on sign-up and on every change. Exact
    duplicates are removed here; turning versions into SCD type 2 validity
    ranges happens in gold.dim_customers. The table is small (~110k rows), so it
    is rebuilt on every run instead of being maintained incrementally.
-#}

with parsed as (

    select
        try_cast(payload ->> 'customer_id' as bigint)     as customer_id,
        {{ json_text('first_name') }}                      as first_name,
        {{ json_text('last_name') }}                       as last_name,
        lower({{ json_text('email') }})                    as email,
        upper({{ json_text('country_code') }})             as country_code,
        {{ json_text('city') }}                            as city,
        lower({{ json_text('tier') }})                     as tier,
        {{ parse_timestamp("payload ->> 'signup_ts'") }}   as signup_ts,
        {{ parse_timestamp("payload ->> 'updated_at'") }}  as updated_at,
        _load_id,
        _batch_date,
        _line_number
    from {{ source('bronze', 'customers_raw') }}

)

select
    customer_id,
    first_name,
    last_name,
    email,
    coalesce(regexp_full_match(email, '[^@\s]+@[^@\s]+\.[a-z]{2,}'), false) as is_email_valid,
    country_code,
    city,
    tier,
    signup_ts,
    updated_at,
    _load_id,
    _batch_date
from parsed
where customer_id is not null
  and updated_at is not null
qualify row_number() over (
    partition by customer_id, updated_at
    order by _load_id, _line_number
) = 1
