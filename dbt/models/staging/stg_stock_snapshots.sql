select cast(snapshot_date as date) as report_date, trim(warehouse) as warehouse,
       upper(trim(sku)) as sku, cast(units_available as bigint) as units_available,
       cast(_loaded_at as timestamp) as _loaded_at
from {{ ref('demo_stock') }}
