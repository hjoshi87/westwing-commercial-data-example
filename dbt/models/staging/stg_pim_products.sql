-- Selectively captured synthetic history, NOT a reconstruction from current rows.
select upper(trim(sku)) as sku, trim(name) as name,
       coalesce(nullif(trim(category), ''), 'Unknown') as category,
       lower(trim(status)) as status,
       cast(valid_from as date) as valid_from, cast(valid_to as date) as valid_to,
       cast(updated_at as timestamp) as updated_at,
       cast(_loaded_at as timestamp) as _loaded_at
from {{ ref('demo_product_history') }}
