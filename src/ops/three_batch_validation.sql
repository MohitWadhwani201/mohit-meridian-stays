-- Run after landing batches 001, 002 and 003 and after the corresponding pipeline updates.
SELECT entity, batch_id, source_records_selected, records_landed, bad_records_injected, status
FROM ${catalog}.landing.ingestion_manifest
WHERE batch_id IN ('batch_001','batch_002','batch_003')
ORDER BY entity, batch_number;

-- Payments are a synthetic second fact, generated from the same booking cohort.
SELECT _batch_id, COUNT(*) AS payment_rows, COUNT(DISTINCT payment_id) AS distinct_payment_ids,
       SUM(CASE WHEN booking_id IS NULL THEN 1 ELSE 0 END) AS null_booking_ids,
       SUM(CASE WHEN payment_amount <= 0 THEN 1 ELSE 0 END) AS invalid_amounts
FROM ${catalog}.bronze.payments
GROUP BY _batch_id ORDER BY _batch_id;

-- Confirm booking source records are not repeated across landed batches (excluding injected duplicate key defects).
SELECT booking_id, COUNT(DISTINCT _batch_id) AS batch_count
FROM ${catalog}.bronze.bookings
WHERE booking_id IS NOT NULL
GROUP BY booking_id HAVING COUNT(DISTINCT _batch_id) > 1;

-- Delta history and time travel demonstration.
DESCRIBE HISTORY ${catalog}.bronze.bookings;
SELECT COUNT(*) FROM ${catalog}.bronze.bookings VERSION AS OF 0;
