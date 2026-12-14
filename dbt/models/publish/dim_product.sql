with keys as (
    select sku from {{ ref('stg_pim_products') }}
    union select sku from {{ ref('stg_orders_lines') }}
    union select sku from {{ ref('stg_stock_snapshots') }}
), latest as (
    select sku, name, valid_from from {{ ref('stg_pim_products') }}
    qualify row_number() over (partition by sku order by valid_from desc) = 1
)
select k.sku, coalesce(p.name, 'Unknown product') as name,
       p.sku is null as is_unknown_product
from keys k left join latest p on k.sku = p.sku
-- Retain last observed label for deleted products; this is not active assortment.
