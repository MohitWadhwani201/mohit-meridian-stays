-- =============================================================================
-- Project Meridian — 3-Batch Incremental Validation & Time-Travel Proof Queries
-- Replace ${catalog} with meridian_t12_dev (or test/prod catalog).
-- =============================================================================

-- 1. Landing manifest: confirm batch_001, batch_002, batch_003 files & counts
SELECT
  entity,
  table_role,
  batch_id,
  batch_number,
  source_records_selected,
  records_landed,
  bad_records_injected,
  target_path,
  landing_timestamp,
  status
FROM ${catalog}.landing.ingestion_manifest
ORDER BY entity, batch_number;

-- 2. Prove disjoint business keys across batches (apart from injected duplicates)
SELECT
  booking_id,
  COUNT(DISTINCT _batch_id) AS batches_containing_key,
  COLLECT_SET(_batch_id) AS batch_list
FROM ${catalog}.bronze.bookings
WHERE booking_id IS NOT NULL
GROUP BY booking_id
HAVING COUNT(DISTINCT _batch_id) > 1;

-- 3. Bronze row counts per batch (proves no accidental full replication)
SELECT
  _batch_id,
  COUNT(*) AS bronze_rows,
  COUNT(DISTINCT _source_file) AS distinct_files
FROM ${catalog}.bronze.bookings
GROUP BY _batch_id
ORDER BY _batch_id;

-- 4. Verify bad-data injection log matches quarantined records
SELECT
  batch_id,
  injection_type,
  COUNT(*) AS injected_count
FROM ${catalog}.ops.bad_data_injection_log
GROUP BY batch_id, injection_type
ORDER BY batch_id, injection_type;

SELECT
  _source_table,
  _batch_id,
  _quarantine_reason,
  COUNT(*) AS quarantined_count
FROM ${catalog}.ops.silver_quarantine
GROUP BY _source_table, _batch_id, _quarantine_reason
ORDER BY _source_table, _batch_id, _quarantine_reason;

-- 5. Bronze -> Silver + Quarantine reconciliation for bookings
SELECT
  (SELECT COUNT(*) FROM ${catalog}.bronze.bookings) AS bronze_rows,
  (SELECT COUNT(*) FROM ${catalog}.silver.bookings) AS silver_rows,
  (SELECT COUNT(*) FROM ${catalog}.ops.silver_quarantine WHERE _source_table = 'bookings') AS quarantine_rows,
  (SELECT COUNT(*) FROM ${catalog}.bronze.bookings)
    - (
      (SELECT COUNT(*) FROM ${catalog}.silver.bookings)
      + (SELECT COUNT(*) FROM ${catalog}.ops.silver_quarantine WHERE _source_table = 'bookings')
    ) AS variance;

-- 6. Delta history & time travel proof on Bronze bookings
DESCRIBE HISTORY ${catalog}.bronze.bookings;

-- Example time-travel check (replace VERSION 0 with an earlier version from DESCRIBE HISTORY)
SELECT COUNT(*) AS version_0_rows
FROM ${catalog}.bronze.bookings VERSION AS OF 0;

-- 7. Verify Properties SCD Type 2 history (current + historical versions)
SELECT
  property_id,
  base_price,
  max_guests,
  __START_AT,
  __END_AT
FROM ${catalog}.silver.properties_scd2
WHERE property_id IN (
  SELECT property_id
  FROM ${catalog}.silver.properties_scd2
  GROUP BY property_id
  HAVING COUNT(*) > 1
)
ORDER BY property_id, __START_AT;

-- 8. Quality gate history
SELECT *
FROM ${catalog}.ops.dq_gate_results
ORDER BY checked_at DESC, check_name;
