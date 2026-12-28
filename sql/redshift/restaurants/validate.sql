-- Reconcile Redshift's physical row count with the inspected S3 baseline.
-- A repeated identifier is not necessarily a duplicate record.
-- This is a report, not an automatic failure gate.
-- Earlier S3 ID check: 120 distinct, 121 repeated non-null, zero null.
WITH metrics AS (
SELECT
    241 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT restaurant_id) AS distinct_ids,
    COUNT(*) - COUNT(restaurant_id) AS null_ids,
    COUNT(restaurant_id) - COUNT(DISTINCT restaurant_id) AS repeated_nonnull_ids
FROM raw_data.restaurants
)
SELECT
    expected_rows,
    total_rows,
    distinct_ids,
    null_ids,
    repeated_nonnull_ids,
    CASE WHEN expected_rows = total_rows THEN 'PASS' ELSE 'FAIL' END AS row_count_status
FROM metrics;
