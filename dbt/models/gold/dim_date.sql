{#- Calendar dimension, one row per day, plus an "unknown" row (date_key = -1). -#}

with days as (

    select cast(d as date) as date_day
    from range(
        date '{{ var("date_spine_start") }}',
        date '{{ var("date_spine_end") }}' + interval 1 day,
        interval 1 day
    ) as t(d)

)

select
    {{ date_key('date_day') }}                      as date_key,
    date_day,
    year(date_day)                                  as year,
    quarter(date_day)                               as quarter,
    month(date_day)                                 as month,
    monthname(date_day)                             as month_name,
    strftime(date_day, '%Y-%m')                     as year_month,
    weekofyear(date_day)                            as iso_week,
    isodow(date_day)                                as day_of_week,
    dayname(date_day)                               as day_name,
    isodow(date_day) in (6, 7)                      as is_weekend,
    month(date_day) = day(date_day) and month(date_day) >= 9 as is_double_day_sale
from days

union all

select -1, null, null, null, null, 'Unknown', 'Unknown', null, null, 'Unknown', null, null
