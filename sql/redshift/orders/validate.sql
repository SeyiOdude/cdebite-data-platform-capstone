-- Reconcile Redshift's physical row count with the inspected S3 baseline.
-- A repeated identifier is not necessarily a duplicate record.
-- This is a report, not an automatic failure gate.
-- Earlier S3 ID check: 15,500 distinct, 0 repeated non-null, zero null.
WITH metrics AS (
SELECT
    15500 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT order_id) AS distinct_ids,
    COUNT(*) - COUNT(order_id) AS null_ids,
    COUNT(order_id) - COUNT(DISTINCT order_id) AS repeated_nonnull_ids
FROM raw_data.orders
)
SELECT
    expected_rows,
    total_rows,
    distinct_ids,
    null_ids,
    repeated_nonnull_ids,
    CASE WHEN expected_rows = total_rows THEN 'PASS' ELSE 'FAIL' END AS row_count_status
FROM metrics;
