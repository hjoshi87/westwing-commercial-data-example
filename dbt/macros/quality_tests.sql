{% test unique_grain(model, columns) %}
select {{ columns | join(', ') }}, count(*) as row_count
from {{ model }}
group by {{ columns | join(', ') }} having count(*) > 1
{% for column in columns %} or {{ column }} is null {% endfor %}
{% endtest %}

{% test no_overlaps(model, keys, start_column='valid_from', end_column='valid_to') %}
with periods as (
    select *, max(cast({{ end_column }} as date)) over (
        partition by {{ keys | join(', ') }} order by cast({{ start_column }} as date)
        rows between unbounded preceding and 1 preceding
    ) as previous_end
    from {{ model }}
)
select * from periods
where cast({{ start_column }} as date) >= cast({{ end_column }} as date)
   or cast({{ start_column }} as date) < previous_end
   or {{ start_column }} is null or {{ end_column }} is null
{% endtest %}
