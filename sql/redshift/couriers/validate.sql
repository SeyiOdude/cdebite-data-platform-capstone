-- Compare with the S3 baseline: 150 rows, 150 distinct IDs, 0 null IDs.
-- This query reports metrics; the runner does not enforce those thresholds.
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT courier_id) AS distinct_couriers,
    COUNT(*) - COUNT(courier_id) AS null_courier_ids,
    COUNT(courier_id) - COUNT(DISTINCT courier_id) AS repeated_nonnull_ids
FROM raw_data.couriers;
