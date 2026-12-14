with sales as (
    select s.report_date, p.category, s.country,
           sum(s.net_sales) as net_sales, sum(s.units_sold) as units_sold
    from {{ ref('fct_sales') }} s
    left join {{ ref('int_product_market_daily') }} p
      on s.sku = p.sku and s.country = p.country and s.report_date = p.report_date
    group by s.report_date, p.category, s.country
), stock as (
    select s.report_date, coalesce(p.category, 'Unknown') as category, w.country,
           sum(s.units_available) as units_available
    from {{ ref('stg_stock_snapshots') }} s
    join {{ ref('demo_warehouses') }} w on s.warehouse = w.warehouse
    left join {{ ref('int_product_market_daily') }} p
      on s.sku = p.sku and w.country = p.country and s.report_date = p.report_date
    where w.allocation_status = 'exclusive' and w.country is not null
    group by s.report_date, coalesce(p.category, 'Unknown'), w.country
), content as (
    select report_date, category, country,
           case when min(case when has_defined_rules then 1 else 0 end) = 1
                then sum(filled_attributes) end as filled_attributes,
           case when min(case when has_defined_rules then 1 else 0 end) = 1
                then sum(required_attributes) end as required_attributes
    from {{ ref('int_content_completeness') }} group by report_date, category, country
), keys as (
    select report_date, category, country from sales
    union select report_date, category, country from stock
    union select report_date, category, country from content
)
select k.report_date, k.category, k.country, cov.reporting_currency,
       case when cov.orders_complete then coalesce(s.net_sales, 0) end as net_sales,
       case when cov.orders_complete then coalesce(s.units_sold, 0) end as units_sold,
       case when cov.stock_complete then i.units_available end as units_available,
       case when cov.content_complete then t.filled_attributes end as filled_attributes,
       case when cov.content_complete then t.required_attributes end as required_attributes,
       case when cov.content_complete then t.filled_attributes * 1.0 / nullif(t.required_attributes, 0) end as content_completeness,
       coalesce(cov.orders_complete, false) as orders_complete,
       coalesce(cov.stock_complete, false) as stock_complete,
       coalesce(cov.content_complete, false) as content_complete
from keys k
left join sales s using (report_date, category, country)
left join stock i using (report_date, category, country)
left join content t using (report_date, category, country)
left join {{ ref('demo_market_days') }} cov
 on k.country = cov.country and k.report_date = cast(cov.report_date as date)
