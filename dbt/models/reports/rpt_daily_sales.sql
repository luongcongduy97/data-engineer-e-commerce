{#- Daily KPIs. Net revenue excludes cancelled and returned orders. -#}

select
    d.date_day                                                         as order_date,
    d.day_name,
    d.is_weekend,
    d.is_double_day_sale,
    count(*)                                                           as orders,
    count(*) filter (where f.is_cancelled)                             as cancelled_orders,
    count(*) filter (where f.is_returned)                              as returned_orders,
    count(distinct f.customer_id)                                      as buyers,
    sum(f.units)                                                       as units,
    sum(f.gross_amount)                                                as gross_merchandise_value,
    sum(f.net_merchandise_amount) filter (where f.is_revenue)          as net_revenue,
    round(sum(f.net_merchandise_amount) filter (where f.is_revenue)
          / nullif(count(*) filter (where f.is_revenue), 0), 2)        as average_order_value
from {{ ref('fact_orders') }} f
join {{ ref('dim_date') }} d
    on d.date_key = f.order_date_key
group by all
order by order_date
