{#-
    Acquisition-cohort retention: customers grouped by sign-up month, and the share
    of each cohort that placed a (non-cancelled) order N months after signing up.
    Only cohorts that signed up inside the observed order window are included.
-#}

with window_start as (

    select date_trunc('month', min(order_ts)) as first_month
    from {{ ref('fact_orders') }}

),

customers as (

    select
        customer_id,
        date_trunc('month', signup_ts) as cohort_month
    from {{ ref('dim_customers') }}
    where is_current
      and customer_id is not null
      and signup_ts >= (select first_month from window_start)

),

cohort_sizes as (

    select cohort_month, count(*) as cohort_size
    from customers
    group by cohort_month

),

activity as (

    select distinct
        customer_id,
        date_trunc('month', order_ts) as activity_month
    from {{ ref('fact_orders') }}
    where customer_id is not null
      and not is_cancelled

)

select
    strftime(c.cohort_month, '%Y-%m')                          as cohort_month,
    datediff('month', c.cohort_month, a.activity_month)        as months_since_signup,
    s.cohort_size,
    count(distinct a.customer_id)                              as active_customers,
    round(count(distinct a.customer_id) / s.cohort_size, 4)    as retention_rate
from customers c
join activity a
    on a.customer_id = c.customer_id
   and a.activity_month >= c.cohort_month
join cohort_sizes s
    on s.cohort_month = c.cohort_month
group by c.cohort_month, a.activity_month, s.cohort_size
order by cohort_month, months_since_signup
