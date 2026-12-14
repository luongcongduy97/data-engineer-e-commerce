{#-
    Data-quality budget: fails when more than max_share (0..1) of the rows match
    the condition. Some defects are expected and handled, but a sudden jump means
    something upstream broke.
-#}
{% test max_share_of_rows(model, condition, max_share, column_name=none) %}
with stats as (
    select
        count(*) filter (where {{ condition }}) as matching_rows,
        count(*)                                as total_rows
    from {{ model }}
)
select *
from stats
where total_rows > 0
  and matching_rows > {{ max_share }} * total_rows
{% endtest %}
