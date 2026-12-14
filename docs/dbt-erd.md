# Part 2 - dbt ERD

[Repository overview](../README.md) | [Part 1 - ingestion ERD](ingestion-erd.md)

Logical entities and grains for the **selected runnable project**, aligned with
[model definitions/tests](../dbt/models/schema.yml). `PK` means a tested/logical
key, not a physically enforced primary key. Dotted lines show logical matching,
upsert input or aggregation; they are not a claim that every edge is an SQL
foreign-key constraint. `demo_*` entities are synthetic interfaces, not new
production ingestion tables or dimensions.

```mermaid
erDiagram
    stg_pim_products o|..o{ int_product_market_daily : effective_date_match
    demo_assortment o|..o{ int_product_market_daily : eligible_market_interval
    demo_market_days o|..o{ int_product_market_daily : market_and_day
    int_product_market_daily ||..o| int_content_completeness : eligible_subset
    int_content_completeness o|..o{ stg_pim_attributes : observed_attribute_values
    demo_required_attributes }o..o{ int_content_completeness : category_market_date_rules
    stg_orders_lines ||..|| fct_sales : version_aware_upsert
    dim_product ||..o{ fct_sales : sku_membership
    int_product_market_daily ||..o{ fct_sales : historical_sales_classification
    demo_warehouses ||..o{ stg_stock_snapshots : warehouse_mapping
    int_product_market_daily o|..o{ stg_stock_snapshots : exclusive_market_SKU_and_day
    stg_stock_snapshots ||..o| pub_shared_stock_daily : shared_or_unassigned_subset
    pub_product_performance_daily ||..o{ fct_sales : aggregate_after_category_lookup
    pub_product_performance_daily o|..o{ stg_stock_snapshots : aggregate_exclusive_stock_only
    pub_product_performance_daily o|..o{ int_content_completeness : aggregate_attribute_counts
    demo_market_days o|..o{ pub_product_performance_daily : currency_and_coverage

    stg_pim_products {
        string sku PK
        date valid_from PK
        date valid_to "exclusive"
        string name
        string category
        string status
    }
    stg_pim_attributes {
        string sku PK
        string country PK
        date report_date PK
        string attribute_name PK
        string attribute_value "blank becomes null"
    }
    stg_orders_lines {
        string order_line_id PK
        string sku
        string country
        date report_date
        integer source_version
        boolean is_deleted
    }
    stg_stock_snapshots {
        string sku PK
        string warehouse PK
        date report_date PK
        integer units_available "closing balance"
    }
    demo_assortment {
        string sku PK
        string country PK
        date valid_from PK
        date valid_to "exclusive"
    }
    demo_market_days {
        date report_date PK
        string country PK
        string reporting_currency
        boolean orders_complete
        boolean stock_complete
        boolean content_complete
    }
    demo_required_attributes {
        string category PK
        string country PK
        string attribute_name PK
        date valid_from PK
        date valid_to "exclusive"
    }
    demo_warehouses {
        string warehouse PK
        string country "nullable for shared or unassigned"
        string allocation_status
    }
    int_product_market_daily {
        string sku PK
        string country PK
        date report_date PK
        string category "valid on report date or Unknown"
        boolean is_eligible
        boolean is_unknown_category
        boolean is_unknown_market
    }
    int_content_completeness {
        string sku PK
        string country PK
        date report_date PK
        string category
        integer filled_attributes
        integer required_attributes
        boolean has_defined_rules
        number content_completeness
    }
    dim_product {
        string sku PK
        string name "last observed label"
        boolean is_unknown_product
    }
    fct_sales {
        string order_line_id PK
        string sku FK
        string country
        date report_date
        string currency
        number net_sales
        integer units_sold
        integer source_version
        boolean is_deleted
    }
    pub_shared_stock_daily {
        string sku PK
        string warehouse PK
        date report_date PK
        integer units_available
        string allocation_status
    }
    pub_product_performance_daily {
        date report_date PK
        string category PK
        string country PK
        string reporting_currency
        number net_sales
        integer units_sold
        integer units_available
        integer filled_attributes
        integer required_attributes
        number content_completeness
    }
```

## Join and aggregation rules

1. **Staging -> Intermediate -> Publish.** The four `stg_*` entities clean inputs;
   the two `int_*` entities apply reusable history/eligibility/content logic;
   `dim_product`, `fct_sales` and both `pub_*` outputs are Publish models.
2. Match product and assortment intervals using **`valid_from <= report_date <
   valid_to`**. Missing product history remains Unknown, not a dropped fact.
   Eligibility controls content, not whether historical sales/stock survive.
3. Attribute/rule evaluation is intentionally many values/rules per eligible SKU
   and day. Match category, country, effective date and attribute name, then count
   into **one content row per SKU/country/day**. Do not join these raw rows to sales.
4. The report's three **internal CTEs**, not extra models/tables, independently
   aggregate sales, exclusive-market stock and content to **date/category/country**.
   Their unique-key UNION forms the reporting spine; only then are aggregates
   left joined on all three keys. Report edges above represent aggregation, not
   permission to join detailed facts together.
5. Stock follows `warehouse -> country` **only for approved exclusive mappings**,
   then uses the daily product mapping for category. Shared/unassigned balances
   go only to `pub_shared_stock_daily`; they are not repeated across countries.
   The market-stock aggregate lives inside the report, not a separate fact in
   this compact selection. Daily inventory is not additive across dates.
6. Content is `sum(filled)/nullif(sum(required),0)`, never average percentages.
   Missing rules/coverage yield null; zero sales requires complete order delivery.
   Coverage flags also exist in the report but are omitted from its box for space.

The 1:1 staging-to-sales relationship describes a normal complete build at aligned
cutoffs. Incremental sales can retain a newer version than a deliberately replayed
old staging input; source versions prevent that replay overwriting the fact.
The dimension's SKU relationship is tested; category is deliberately **not** taken
from the current-label dimension when classifying historical facts.

Only representative columns/types are drawn. Detailed prices, order IDs and
source/load timestamps remain in the SQL models. No separate date/country/warehouse
dimensions or pricing/semantic SQL models are invented here: those were omitted
from the compact code selection. Future semantic definitions remain within Publish.
