# Westwing Commercial Data - selected examples

Optional take-home code, not a production platform: **4 core Python modules,
10 dbt models, synthetic data and focused tests**. This folder stands alone;
no credentials, cloud accounts or original-project files are required.

**GitHub-renderable ERDs:** [Part 1 - ingestion](docs/ingestion-erd.md) |
[Part 2 - dbt models](docs/dbt-erd.md). Both use Mermaid with logical keys/grains;
the ingestion diagram separates the implemented archive from the illustrative
Snowflake handoff.

## Architecture and ten-minute walkthrough

```text
PIM REST (mocked) -> validated snapshots -> deterministic hash diff
                                        -> raw + changes + manifest
Design only: approved S3 -> Snowflake COPY / versioned current state -> dbt
Existing order/stock domain interfaces -----------------------------> dbt

 ingestion/       contracts.py, http_adapter.py, snapshot.py, archive.py
 fixtures/        two four-product PIM observations
 dbt/models/      staging/ -> intermediate/ -> publish/
 dbt/seeds/       eight tiny synthetic interfaces
 dbt/tests/, macros/   essential grain, history and reconciliation checks
 tests/           seven ingestion tests + one actual-dbt integration scenario
 warehouse/       one unexecuted Snowflake loading/projection fragment
```

Start with [snapshot comparison](ingestion/snapshot.py), [HTTP handling](ingestion/http_adapter.py)
and [archive publication](ingestion/archive.py). Then read the
[daily mapping](dbt/models/intermediate/int_product_market_daily.sql),
[incremental sales](dbt/models/publish/fct_sales.sql) and
[report](dbt/models/publish/pub_product_performance_daily.sql).

| Selected model | Grain / purpose |
| --- | --- |
| stg_pim_products | SKU/effective interval; selected observed category/name/status history |
| stg_pim_attributes | SKU/country/day/attribute; null/blank cleaning |
| stg_orders_lines | Stable order_line_id, latest immutable version; domain adapter |
| stg_stock_snapshots | SKU/warehouse/day closing balance; domain adapter |
| int_product_market_daily | SKU/country/day; historical classification versus active eligibility |
| int_content_completeness | Eligible SKU/country/day; filled and required attribute counts |
| dim_product | Global SKU; retained deleted labels and flagged unknown members |
| fct_sales | Stable order_line_id; incremental state including cancellations/deletes |
| pub_shared_stock_daily | SKU/warehouse/day; shared/unassigned stock, not market allocation |
| pub_product_performance_daily | Date/category/country; independent sales, stock and content aggregates |

## Design decisions

- **Extraction:** injected GET transport with timeout, page/retry limits, bounded
  backoff and Retry-After. Permanent errors fail. Records stream by page; a later
  error means incomplete delivery, even if earlier records were yielded.
- **Snapshot fallback:** canonical SHA-256 preserves null versus missing and array
  order. Compare only complete same-scope observations. Snapshot 2 has **1 insert,
  2 updates, 1 delete**; removed color survives in before/raw history. Fixture
  completeness is not proof of a real API's snapshot consistency.
- **Reprocessing/recovery:** stable event IDs, immutable paths, conflict/checksum
  gates, bounded change batches and disk-spooled compressed files. Publish the
  manifest last. Unknown raw fields survive. Local hard links are not S3 or a
  tested power-loss guarantee; no durable extraction checkpoint is implemented.
- **Report correctness:** aggregate sales, allocated stock and content separately,
  then join on all reporting keys. No order-line-to-attribute/fact-to-fact join.
  The UNION intentionally builds unique reporting keys. Assortment expansion is
  bounded by explicit market/dates and effective intervals, not a global Cartesian
  product. Inactive products retain historical fact classification.
- **Metrics:** completed nondeleted quantity x unit net price; weighted content
  `sum(filled)/nullif(sum(required),0)`, counting absent required attributes.
  Undefined rules and missing delivery remain unknown. Zero sales requires
  complete order coverage. Inventory is a closing balance, never summed over dates.
- **Scope:** explicit public columns; one incremental fact; other small models
  rebuild. Omit pass-through models, not their business rules. Documented grains,
  [dbt tests/metadata](dbt/models/schema.yml) and an enforced product-dimension
  contract protect interfaces. Publish ownership/SLA/versioning are proposed,
  not agreed Westwing contracts.

## Run

Python 3.11+. Ingestion uses only the standard library; dbt needs the three pinned
packages in [requirements.txt](requirements.txt). From **this folder**, PowerShell:

```powershell
py -3.11 -m venv .venv
./.venv/Scripts/python.exe -m pip install -r requirements.txt
./.venv/Scripts/python.exe -B -m unittest discover -s tests -v
./.venv/Scripts/python.exe -B -m ingestion.snapshot --current fixtures/snapshot_2.json --previous fixtures/snapshot_1.json --max-records 1
./.venv/Scripts/python.exe -B -m ingestion.archive output/synthetic-pim/catalogue-global/snapshot-2/manifest.json
```

For ingestion-only tests without installed packages:
`python -B -S -m unittest discover -s tests -p test_ingestion.py -v`.
The full suite copies only this dbt project into a disposable directory under
`.local/`, runs dbt and removes runtime output. No parent-project imports/profiles.
For interactive exploration:

```powershell
cd dbt
Copy-Item profiles.example.yml profiles.yml
New-Item -ItemType Directory -Force .local | Out-Null
../.venv/Scripts/dbt.exe debug --profiles-dir . --no-version-check
../.venv/Scripts/dbt.exe build --full-refresh --profiles-dir . --no-version-check
../.venv/Scripts/dbt.exe build --profiles-dir . --vars '{demo_batch: 2}' --no-version-check
```

Unix equivalents: `python3.11 -m venv .venv`, `.venv/bin/python`, `.venv/bin/dbt`,
`cp` and `mkdir -p .local`. Unix execution was not tested. Environments, generated
output, compiled SQL, caches and secrets are excluded/ignored.

## Expected results and late changes

| Date | Country | Category | Net sales | Units | Closing stock | Content |
| --- | --- | --- | ---: | ---: | ---: | --- |
| 2026-12-12 | DE | Sofas | EUR 350 | 3 | 30 | 2/4 = 50% |
| 2026-12-12 | DE | Lighting | EUR 0 | 0 | 15 | 2/2 = 100% |

Shared **12/day** and unassigned **3/day** stay separate. FR's weighted content is
**3/5**, not average SKU percentages. Day-2 inactive S102 still contributes EUR 90
and 9 stock units to Chairs, but leaves content eligibility. U999's EUR 10 sale
remains Unknown with dimension/mapping flags.

Batch 2 adds a late cancellation and explicit line delete: prior-day DE Sofas
becomes **EUR 100 / 1 unit**. Immutable versions, not order dates, control replacement;
zero-contribution tombstones retain their versions. Tests actually downgrade the
staging input before stale replay and compare every public output with a full
rebuild. Reset with a **full refresh**, default batch 1; lowering a batch alone
must not overwrite newer state. No date-max-only watermark.

## Source contracts and assumptions

The brief's PIM fields are `sku,name,category,status,price,currency,updated_at,
_loaded_at`; attributes are `sku,attribute_name,attribute_value,_loaded_at`.
The archive contains whole JSON observations plus source/scope/run/event/SKU,
operation and before/after envelopes. Snapshot deletion time is unknown between
observations. [Snowflake SQL](warehouse/load_example.sql) sketches flat projections;
no deployed tables or successful cloud integration are claimed.

Copied fixtures are aligned: day-1 L201, day-2 S102 category/status change, N301
insert, X001 delete. Tests compare archived selected product fields and DE
attributes with dbt fixtures, including removed color. **Python does not populate
these CSVs**. FR localization, daily assortment, effective dates, required rules,
warehouse mapping and delivery coverage are explicit fixture enrichment. Only
selected fields have queryable history; other captured attributes remain raw.

Demo types: text keys/currencies, DATE report/validity fields, UTC-convention
TIMESTAMPs, DECIMAL(18,2) prices/revenue, integer units/versions and boolean flags.
Raw attributes may be nested JSON/VARIANT; selected content is scalar text.
Warehouse `_loaded_at` is separate from observation time. Production precision,
timezone and freshness contracts remain unconfirmed.

Added order fields: stable order_line_id, source_version, source_updated_at,
is_deleted and batch_id. Orders/stock are **fixtures of existing governed Publish
interfaces**, not ingestion or new ownership. Confirm global SKU, actual PIM
deletes/completeness, localization, domain owners/keys/corrections, allocation,
recognition/FX, retention, access and SLAs. EUR per market is assumed; no returns,
VAT/discount rules or COGS/margin data is invented.

## Deliberate exclusions / production considerations

No alternate connector, live HTTP/auth, infrastructure, orchestration, S3 upload,
durable state transaction or deployed release. Snapshot comparison/verifier use
small in-memory keyed observations; at catalogue scale use streaming and durable
indexed hashes/state. No performance/cost improvement is claimed. Real dbt adapters
would consume agreed `source()`/governed interfaces, not invented source names.

Use captured raw history and versioned tombstones; Snowflake Streams cannot see
unlanded source deletes. Build/test a candidate schema before release and retain
rollback. Ingestion and Publish checkpoints are independent. If targeted report
refresh is justified, collect old **and** new groups from independent product,
order, stock, content, rule and mapping checkpoints; recompute whole affected
groups and remove vanished groups. That algorithm/freshness monitoring is design only.

**Pricing/semantics belong inside Publish.** Add separate normalized price history
(SKU/market/currency/source/type/validity), never replace transaction revenue with
catalogue/recommended prices. Omnia is only illustrative. Reconcile in parallel
and preserve/version contracts before switching sources. BI/AI should share sales
in one currency, weighted content and explicit-date closing/complete-period average
stock. Clarify ambiguous 'last week stock'; no unrestricted inventory SUM. Warehouse
roles/policies, not dbt visibility, enforce access. Additional pricing/semantic SQL
and unused wrappers are intentionally omitted.

## Actual validation

Windows / Python 3.11.9 / dbt-core 1.10.15 / dbt-duckdb 1.10.0 / DuckDB 1.4.2.
Executed: **7 standard-library ingestion tests passed**, plus **1 standalone dbt
integration scenario passed**, including **24 dbt data tests** on baseline and
corrected/full-rebuild candidates. Both snapshot/archive CLIs ran successfully.
The [tests](tests/) cover source/archive consistency, retries/replay, real dbt
builds, grain/overlaps/reconciliation, bad mapping/currency rejection, coverage
nulls, undefined rules, weighted counts, closing stock and incremental/full equivalence.
Cloud loading, real freshness, security policies, durable checkpoints, Snowflake
execution, catalogue-scale performance and production migration remain untested.

Extraction review also corrected mixed CSV line endings and a local catalog/schema
name collision; aligned the copied PIM timelines; normalized line IDs before
version selection; removed public wildcard projections; and strengthened the
stale-replay test to actually replace its upstream view. No original files changed.
