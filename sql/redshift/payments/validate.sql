-- Reconcile Redshift's physical row count with the inspected S3 baseline.
-- A repeated identifier is not necessarily a duplicate record.
-- This is a report, not an automatic failure gate.
-- Earlier S3 ID check: 17,327 distinct, 2 repeated non-null, zero null.
WITH metrics AS (
SELECT
    17329 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT payment_id) AS distinct_ids,
    COUNT(*) - COUNT(payment_id) AS null_ids,
    COUNT(payment_id) - COUNT(DISTINCT payment_id) AS repeated_nonnull_ids
FROM raw_data.payments
)
SELECT
    expected_rows,
    total_rows,
    distinct_ids,
    null_ids,
    repeated_nonnull_ids,
    CASE WHEN expected_rows = total_rows THEN 'PASS' ELSE 'FAIL' END AS row_count_status
FROM metrics;
