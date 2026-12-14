with keys as (
    select a.sku, a.country, d.report_date
    from {{ ref('demo_assortment') }} a join {{ ref('demo_market_days') }} d
      on a.country = d.country and d.report_date >= cast(a.valid_from as date)
     and d.report_date < cast(a.valid_to as date)
    union select sku, country, report_date from {{ ref('stg_orders_lines') }}
    union
    select s.sku, w.country, s.report_date
    from {{ ref('stg_stock_snapshots') }} s join {{ ref('demo_warehouses') }} w using (warehouse)
    where w.country is not null and w.allocation_status = 'exclusive'
)
select k.sku, k.country, k.report_date,
       coalesce(p.category, 'Unknown') as category, coalesce(p.name, 'Unknown product') as name,
       p.sku is null or p.category = 'Unknown' as is_unknown_category,
       not exists (select 1 from {{ ref('demo_market_days') }} m
                   where m.country = k.country and m.report_date = k.report_date) as is_unknown_market,
       coalesce(p.status = 'active' and a.sku is not null, false) as is_eligible
from keys k
left join {{ ref('stg_pim_products') }} p on k.sku = p.sku
 and k.report_date >= p.valid_from and k.report_date < p.valid_to
left join {{ ref('demo_assortment') }} a on k.sku = a.sku and k.country = a.country
 and k.report_date >= cast(a.valid_from as date) and k.report_date < cast(a.valid_to as date)
