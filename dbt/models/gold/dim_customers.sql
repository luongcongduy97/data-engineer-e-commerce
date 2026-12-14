{#-
    Customer dimension, SCD type 2.

    * A new version starts only when a tracked attribute really changes; records
      re-sent by the CRM without changes are collapsed (row-hash comparison).
    * The first version is valid from 1900-01-01 so that orders placed before the
      sign-up record arrived (late-arriving dimension) still find a version.
    * customer_sk = md5(customer_id, version start): stable across full rebuilds,
      which is what lets the incremental fact tables keep their foreign keys.
-#}

with versions as (

    select
        *,
        md5(concat_ws('|',
            coalesce(first_name, ''), coalesce(last_name, ''), coalesce(email, ''),
            coalesce(country_code, ''), coalesce(city, ''), coalesce(tier, '')
        )) as attribute_hash
    from {{ ref('stg_customers') }}

),

changes as (

    select *
    from versions
    qualify attribute_hash is distinct from lag(attribute_hash) over (
        partition by customer_id order by updated_at
    )

),

scd as (

    select
        *,
        row_number() over w  as version_number,
        lead(updated_at) over w as next_change_at
    from changes
    window w as (partition by customer_id order by updated_at)

)

select
    {{ surrogate_key(['customer_id', 'updated_at']) }}  as customer_sk,
    customer_id,
    first_name,
    last_name,
    email,
    is_email_valid,
    country_code,
    city,
    tier,
    signup_ts,
    version_number,
    case when version_number = 1 then timestamp '1900-01-01' else updated_at end as valid_from,
    coalesce(next_change_at, timestamp '9999-12-31')    as valid_to,
    next_change_at is null                              as is_current
from scd

union all

select
    {{ unknown_key() }}, null, 'Unknown', 'Unknown', null, false, 'Unknown', 'Unknown',
    'Unknown', null, 1, timestamp '1900-01-01', timestamp '9999-12-31', true
