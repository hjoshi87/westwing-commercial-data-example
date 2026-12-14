with expected as (
    select cast('2026-12-12' as date) as report_date, 'Sofas' as category, 'DE' as country,
           {% if var('demo_batch') | int == 1 %}350{% else %}100{% endif %} as net_sales,
           {% if var('demo_batch') | int == 1 %}3{% else %}1{% endif %} as units_sold,
           30 as units_available, 2 as filled_attributes, 4 as required_attributes
    union all select cast('2026-12-12' as date), 'Lighting', 'DE', 0, 0, 15, 2, 2
)
select 'baseline_example' as issue from expected e
left join {{ ref('pub_product_performance_daily') }} a using (report_date, category, country)
where a.reporting_currency is distinct from 'EUR'
   or a.net_sales is distinct from e.net_sales or a.units_sold is distinct from e.units_sold
   or a.units_available is distinct from e.units_available
   or a.filled_attributes is distinct from e.filled_attributes
   or a.required_attributes is distinct from e.required_attributes
   or a.content_completeness is distinct from e.filled_attributes * 1.0 / e.required_attributes
union all
select 'inactive_historical_category' where not exists (
    select 1 from {{ ref('pub_product_performance_daily') }}
    where report_date = cast('2026-12-13' as date) and country = 'DE'
      and category = 'Chairs' and net_sales = 90 and units_available = 9 and required_attributes is null
)
union all
select 'unknown_fact_retained' where not exists (
    select 1 from {{ ref('pub_product_performance_daily') }}
    where category = 'Unknown' and country = 'FR' and net_sales = 10
)
union all
select 'shared_balance' from {{ ref('pub_shared_stock_daily') }}
where allocation_status = 'shared' group by report_date having sum(units_available) <> 12
