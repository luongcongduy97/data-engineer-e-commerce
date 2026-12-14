{#- Monthly revenue and gross margin per product category (revenue lines only). -#}

select
    d.year_month,
    p.category,
    count(distinct f.order_id)                       as orders,
    sum(f.quantity)                                  as units,
    sum(f.net_amount)                                as net_revenue,
    sum(f.cost_amount)                               as cost,
    sum(f.net_amount) - sum(f.cost_amount)           as gross_margin,
    round((sum(f.net_amount) - sum(f.cost_amount)) / nullif(sum(f.net_amount), 0), 4) as gross_margin_pct
from {{ ref('fact_order_lines') }} f
join {{ ref('dim_date') }} d
    on d.date_key = f.order_date_key
join {{ ref('dim_products') }} p
    on p.product_sk = f.product_sk
where f.is_revenue
group by all
order by d.year_month, net_revenue desc
