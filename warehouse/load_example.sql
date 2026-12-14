-- ILLUSTRATIVE SNOWFLAKE FRAGMENT ONLY; never executed, not a deployment script.
-- Approved existing external stage/dev schema required; replace placeholders.
-- The scheduler verifies the immutable manifest, hashes and exact change files.
COPY INTO <DEV_SCHEMA>.landing_events (event, filename, loaded_at)
FROM (
    SELECT $1, METADATA$FILENAME, CURRENT_TIMESTAMP()
    FROM @<APPROVED_STAGE>/<VERIFIED_RUN_PREFIX>/
)
FILES = ('changes-0001.jsonl.gz') -- exact manifest list; skip COPY for zero changes
FILE_FORMAT = (TYPE = JSON COMPRESSION = GZIP)
ON_ERROR = ABORT_STATEMENT;

-- Before DML: validate counts/scope/schema; reject conflicting event IDs and
-- tied key/versions. validated_full_events is prepared outside the transaction.
-- Snapshot mode: single scope writer checks previous_snapshot_id against its
-- committed baseline, then assigns an increasing application sequence. Never
-- sort opaque snapshot IDs or compare snapshot sequences with source versions.
-- Only FULL replacements are shown; patches would need folding in source order.
-- Carry actual warehouse loaded_at separately from source/observation times.
BEGIN TRANSACTION;
MERGE INTO <DEV_SCHEMA>.product_state t
USING <DEV_SCHEMA>.validated_full_events s
ON t.source = s.source AND t.scope = s.scope AND t.sku = s.sku
WHEN MATCHED AND s.apply_version > t.apply_version THEN UPDATE SET
    payload = IFF(s.operation = 'DELETE', NULL, s.event:after),
    is_deleted = (s.operation = 'DELETE'), apply_version = s.apply_version,
    observed_at = s.event:observed_at::TIMESTAMP_TZ, loaded_at = s.loaded_at
WHEN NOT MATCHED THEN INSERT
    (source, scope, sku, payload, is_deleted, apply_version, observed_at, loaded_at)
VALUES
    (s.source, s.scope, s.sku, IFF(s.operation = 'DELETE', NULL, s.event:after),
     s.operation = 'DELETE', s.apply_version, s.event:observed_at::TIMESTAMP_TZ, s.loaded_at);
-- REQUIRED, intentionally omitted implementation: insert durable applied-event
-- IDs/fingerprints and advance exactly one scope checkpoint in THIS transaction.
-- Abort/ROLLBACK on any error or failed checkpoint compare-and-swap. COPY load
-- history is not permanent event deduplication. Retain tombstone key + version.
COMMIT;

-- Proposed analytical projection: raw_products at current SKU grain. No deployed
-- table contract is claimed. Product source updated_at is NOT warehouse load time.
SELECT sku, payload:name::VARCHAR AS name, payload:category::VARCHAR AS category,
       payload:status::VARCHAR AS status, payload:price::NUMBER(18,2) AS price,
       payload:currency::VARCHAR AS currency,
       payload:updated_at::TIMESTAMP_TZ AS updated_at, loaded_at AS _loaded_at
FROM <DEV_SCHEMA>.product_state WHERE NOT is_deleted;

-- raw_product_attributes: SKU/attribute_name, VARIANT value, actual load time.
-- Full replacement removes absent attributes; raw history retains their old values.
SELECT p.sku, a.key::VARCHAR AS attribute_name, a.value AS attribute_value,
       p.loaded_at AS _loaded_at
FROM <DEV_SCHEMA>.product_state p, LATERAL FLATTEN(INPUT => p.payload:attributes) a
WHERE NOT p.is_deleted;
-- LATERAL expansion is intentional: one row per attribute of its own product,
-- not a catalogue Cartesian join. Selective observed history is separate.
-- Then build/test an isolated dbt candidate and switch a stable release view only
-- on success. Extract checkpoints and Publish release status are independent.
