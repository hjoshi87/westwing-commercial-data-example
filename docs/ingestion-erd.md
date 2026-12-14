# Part 1 - Ingestion ERD

[Repository overview](../README.md) | [Part 2 - dbt ERD](dbt-erd.md)

This is the **logical data structure of the implemented JSON archive**, not a
database deployment. GitHub renders the Mermaid block directly. `PK` marks the
components of a logical composite key; dotted relationships are references or
derivations, not enforced database foreign keys.

```mermaid
erDiagram
    archive_manifest ||--|{ archive_file : lists_verified_files
    archive_manifest ||--o{ change_event : records_change_occurrences
    snapshot_document ||..o{ archive_manifest : current_snapshot
    snapshot_document o|..o{ archive_manifest : optional_previous_snapshot
    snapshot_document ||--o{ product_observation : contains
    product_observation ||--o{ attribute_observation : contains_present_keys

    archive_manifest {
        string source PK
        string scope PK
        string run_id PK
        string snapshot_id "current observation"
        string previous_snapshot_id "nullable for baseline"
        timestamp observed_at
        boolean complete
        json counts "INSERT UPDATE DELETE counts"
    }
    archive_file {
        string source PK, FK "inherited from manifest path"
        string scope PK, FK "inherited from manifest path"
        string run_id PK, FK "inherited from manifest path"
        string name PK
        string kind "raw or changes"
        integer records
        integer bytes
        string sha256
    }
    snapshot_document {
        string source PK
        string scope PK
        string snapshot_id PK
        timestamp observed_at
        boolean complete
        json pagination
    }
    product_observation {
        string source PK, FK "inherited from snapshot"
        string scope PK, FK "inherited from snapshot"
        string snapshot_id PK, FK "inherited from snapshot"
        string sku PK
        string name
        string category
        string status
        number price
        string currency
        timestamp updated_at
    }
    attribute_observation {
        string source PK, FK "inherited from product observation"
        string scope PK, FK "inherited from product observation"
        string snapshot_id PK, FK "inherited from product observation"
        string sku PK, FK
        string attribute_name PK "JSON object key"
        json attribute_value "scalar object array or explicit null"
    }
    change_event {
        string source PK, FK
        string scope PK, FK
        string run_id PK, FK "archive occurrence"
        string event_id PK
        string sku
        string operation "INSERT UPDATE or DELETE"
        string payload_mode "full in this example"
        timestamp source_effective_at "nullable especially snapshot deletes"
        timestamp observed_at
        json before "null for INSERT"
        json after "null for DELETE"
    }
```

## How to read it

- One run has one current snapshot and optionally a previous snapshot from the
  **same source/scope**. A snapshot can appear in several archives, including as
  the next run's baseline. Raw files contain those whole snapshot documents;
  change files contain JSONL events. The manifest lists their exact names/hashes.
- Products and attributes are nested JSON objects, **not additional generated
  tables**. Parent keys shown above are inherited. Unknown product fields and
  nested attribute values remain in the raw document even when not drawn here.
- Event identity hashes `source, scope, snapshot_id, sku`, independent of run ID.
  The diagram keys an **archived occurrence** by run plus event ID: the same stable
  event can appear in another run. Deduplication identity is instead
  `source, scope, event_id`. No durable event-deduplication database is implemented.
- A missing attribute in a full replacement is a removal; explicit null is a
  present key. A missing product means deletion only after verified complete
  same-scope comparison. Before values remain in the event and raw archive.
- The manifest is published last, after immutable files. Zero-change runs have
  raw files but no change files. An incomplete/invalid manifest is never loadable.

## Snowflake handoff - illustrative, not implemented

The [loading fragment](../warehouse/load_example.sql) proposes these interfaces:

| Interface | Logical grain / role |
| --- | --- |
| landing_events | Loaded event occurrence plus filename and warehouse load time; duplicates must be validated |
| validated_full_events | Validated full-state changes with application version, prepared before DML |
| product_state | `source, scope, sku`; current payload, version and retained deletion tombstone |
| raw_products | One nondeleted current SKU under the demo global-SKU assumption |
| raw_product_attributes | One current SKU / present attribute key; value may be VARIANT/null |

Persistent applied-event IDs, checkpoints and their transaction are **not
implemented**. Snapshot IDs are opaque: a controlled scope sequence, not lexical
ID order, would prevent stale state writes. Current projections alone cannot
recover historical category or deleted attribute values.

The dbt examples use aligned but separately supplied fixtures. There is **no
automatic Python-to-dbt bridge**; localized content, market eligibility, rules and
selected effective-dated history are explicit additional analytical inputs.
