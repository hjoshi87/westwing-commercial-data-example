select 'currency_or_market_contract' as issue
from {{ ref('fct_sales') }} s
left join {{ ref('demo_market_days') }} m using (report_date, country)
where m.country is null or s.currency is null or s.currency <> m.reporting_currency
union all
select 'missing_sales_mapping'
from {{ ref('fct_sales') }} s
left join {{ ref('int_product_market_daily') }} p using (sku, country, report_date)
where p.sku is null or (p.category = 'Unknown' and not p.is_unknown_category)
union all
select 'content_bounds_or_undefined_rules'
from {{ ref('int_content_completeness') }}
where filled_attributes < 0 or filled_attributes > required_attributes
   or (required_attributes = 0 and content_completeness is not null)
   or (required_attributes > 0 and content_completeness is distinct from filled_attributes * 1.0 / required_attributes)
union all
select 'warehouse_allocation_contract'
from {{ ref('demo_warehouses') }}
where (allocation_status = 'exclusive' and country is null)
   or (allocation_status <> 'exclusive' and country is not null)
