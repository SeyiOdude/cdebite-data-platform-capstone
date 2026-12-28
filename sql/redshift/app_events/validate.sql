-- Reconcile Redshift's physical row count with the inspected S3 baseline.
-- A repeated identifier is not necessarily a duplicate record.
-- This is a report, not an automatic failure gate.
-- The identifier is a candidate key; its uniqueness has not been established.
WITH metrics AS (
SELECT
    77490 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT event_id) AS distinct_ids,
    COUNT(*) - COUNT(event_id) AS null_ids,
    COUNT(event_id) - COUNT(DISTINCT event_id) AS repeated_nonnull_ids
FROM raw_data.app_events
)
SELECT
    expected_rows,
    total_rows,
    distinct_ids,
    null_ids,
    repeated_nonnull_ids,
    CASE WHEN expected_rows = total_rows THEN 'PASS' ELSE 'FAIL' END AS row_count_status
FROM metrics;
