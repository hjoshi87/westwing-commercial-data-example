select p.sku, p.country, p.report_date, p.category,
       count(r.attribute_name) as required_attributes,
       count(a.attribute_value) as filled_attributes,
       count(r.attribute_name) > 0 as has_defined_rules,
       count(a.attribute_value) * 1.0 / nullif(count(r.attribute_name), 0) as content_completeness
from {{ ref('int_product_market_daily') }} p
left join {{ ref('demo_required_attributes') }} r
 on p.category = r.category and p.country = r.country
 and p.report_date >= cast(r.valid_from as date) and p.report_date < cast(r.valid_to as date)
left join {{ ref('stg_pim_attributes') }} a
 on p.sku = a.sku and p.country = a.country and p.report_date = a.report_date
 and r.attribute_name = a.attribute_name
where p.is_eligible
group by p.sku, p.country, p.report_date, p.category
