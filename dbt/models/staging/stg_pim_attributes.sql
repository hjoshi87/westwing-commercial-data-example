select cast(report_date as date) as report_date, upper(trim(sku)) as sku,
       upper(trim(country)) as country, lower(trim(attribute_name)) as attribute_name,
       nullif(trim(attribute_value), '') as attribute_value,
       cast(_loaded_at as timestamp) as _loaded_at
from {{ ref('demo_attributes') }}
