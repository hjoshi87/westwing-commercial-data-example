-- Grain SKU / warehouse / day; unrecognized warehouses are also retained here.
select s.sku, s.warehouse, s.report_date, s.units_available, s._loaded_at,
       coalesce(w.allocation_status, 'unassigned') as allocation_status
from {{ ref('stg_stock_snapshots') }} s
left join {{ ref('demo_warehouses') }} w on s.warehouse = w.warehouse
where w.country is null or w.allocation_status <> 'exclusive'
