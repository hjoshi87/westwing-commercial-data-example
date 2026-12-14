-- Demo adapter for an existing domain interface, not order ingestion.
select trim(order_line_id) as order_line_id, trim(order_id) as order_id,
       cast(order_ts as timestamp) as order_ts, cast(order_ts as date) as report_date,
       upper(trim(country)) as country, upper(trim(sku)) as sku,
       cast(quantity as integer) as quantity, cast(net_price as decimal(18,2)) as net_price,
       upper(trim(currency)) as currency, lower(trim(status)) as status,
       cast(source_version as bigint) as source_version,
       cast(source_updated_at as timestamp) as source_updated_at,
       cast(_loaded_at as timestamp) as _loaded_at, cast(is_deleted as boolean) as is_deleted
from {{ ref('demo_order_events') }}
where batch_id <= {{ var('demo_batch') }}
qualify row_number() over (partition by trim(order_line_id) order by cast(source_version as bigint) desc) = 1
