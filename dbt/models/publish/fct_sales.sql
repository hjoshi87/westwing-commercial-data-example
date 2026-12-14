{{ config(materialized='incremental', unique_key='order_line_id', incremental_strategy='delete+insert') }}
-- Keep cancelled/deleted states so a late correction replaces its old contribution.
select s.order_line_id, s.order_id, s.sku, s.country, s.report_date, s.order_ts,
       s.quantity, s.net_price, s.currency, s.status, s.source_version,
       s.source_updated_at, s._loaded_at, s.is_deleted,
       cast(case when status = 'completed' and not is_deleted
            then quantity * net_price else 0 end as decimal(18,2)) as net_sales,
       case when status = 'completed' and not is_deleted then quantity else 0 end as units_sold
from {{ ref('stg_orders_lines') }} s
{% if is_incremental() %}
where not exists (
    select 1 from {{ this }} t
    where t.order_line_id = s.order_line_id and t.source_version >= s.source_version
)
{% endif %}
