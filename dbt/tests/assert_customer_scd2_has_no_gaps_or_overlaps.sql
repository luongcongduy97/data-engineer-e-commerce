-- Each customer's versions must tile time exactly: the next version starts where
-- the previous one ends, the first starts at 1900-01-01, the last is open-ended
-- and is the only current one.
with ordered as (
    select
        customer_id,
        version_number,
        valid_from,
        valid_to,
        is_current,
        lag(valid_to) over (partition by customer_id order by valid_from)       as previous_valid_to,
        count(*) over (partition by customer_id)                                as version_count
    from {{ ref('dim_customers') }}
    where customer_id is not null
)
select *
from ordered
where valid_from >= valid_to
   or (version_number = 1 and valid_from <> timestamp '1900-01-01')
   or (version_number > 1 and valid_from <> previous_valid_to)
   or (is_current <> (version_number = version_count))
   or (is_current and valid_to <> timestamp '9999-12-31')
