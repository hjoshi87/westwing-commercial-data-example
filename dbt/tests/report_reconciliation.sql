with source_sales as (
    select report_date, country,
           sum(case when status = 'completed' and not is_deleted then quantity * net_price else 0 end) as net_sales,
           sum(case when status = 'completed' and not is_deleted then quantity else 0 end) as units_sold
    from {{ ref('stg_orders_lines') }} group by report_date, country
), published as (
    select report_date, country, sum(net_sales) as net_sales, sum(units_sold) as units_sold,
           sum(units_available) as units_available
    from {{ ref('pub_product_performance_daily') }} group by report_date, country
), allocated as (
    select s.report_date, w.country, sum(s.units_available) as units_available
    from {{ ref('stg_stock_snapshots') }} s join {{ ref('demo_warehouses') }} w using (warehouse)
    where w.allocation_status = 'exclusive' and w.country is not null
    group by s.report_date, w.country
), raw_stock as (
    select report_date, sum(units_available) as units_available
    from {{ ref('stg_stock_snapshots') }} group by report_date
), classified_stock as (
    select report_date, sum(units_available) as units_available from (
        select report_date, units_available from published
        union all select report_date, units_available from {{ ref('pub_shared_stock_daily') }}
    ) balances group by report_date
)
select 'sales_or_units' as issue from source_sales e full join published a using (report_date, country)
where coalesce(e.net_sales, 0) is distinct from a.net_sales
   or coalesce(e.units_sold, 0) is distinct from a.units_sold
union all
select 'market_stock' from allocated e full join published a using (report_date, country)
where e.units_available is distinct from a.units_available
union all
select 'allocated_plus_shared_stock' from raw_stock e full join classified_stock a using (report_date)
where e.units_available is distinct from a.units_available
