-- Baseline-only control-table reconciliation, not a raw data query.
-- Future incremental registrations are excluded from this initial baseline.
WITH expected AS (
    SELECT 'couriers' AS dataset, 1 AS expected_files, CAST(5262601 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'order_items' AS dataset, 3 AS expected_files, CAST(19058938 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'orders' AS dataset, 1 AS expected_files, CAST(7254364 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'payments' AS dataset, 3 AS expected_files, CAST(17931949 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'restaurants' AS dataset, 3 AS expected_files, CAST(15778723 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'users' AS dataset, 3 AS expected_files, CAST(15975871 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'courier_shifts_incentives' AS dataset, 1 AS expected_files, CAST(5376004 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'marketing_campaigns_promos' AS dataset, 1 AS expected_files, CAST(5248668 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'restaurant_commission_contracts' AS dataset, 1 AS expected_files, CAST(5261865 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'support_refunds_disputes' AS dataset, 1 AS expected_files, CAST(5300236 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'app_events' AS dataset, 31 AS expected_files, CAST(6731213 AS BIGINT) AS expected_bytes
    UNION ALL
    SELECT 'driver_gps_pings' AS dataset, 31 AS expected_files, CAST(7471147 AS BIGINT) AS expected_bytes
),
registered AS (
    SELECT
        dataset,
        COUNT(*) AS registered_files,
        COUNT(DISTINCT s3_key) AS distinct_keys,
        SUM(size_bytes) AS registered_bytes,
        SUM(CASE WHEN etag = '' OR s3_bucket <> 'cdebite-data-lake-000000000000-eu-north-1'
            THEN 1 ELSE 0 END) AS invalid_metadata
    FROM control.loaded_files
    WHERE registration_method = 'baseline_metadata'
    GROUP BY dataset
)
SELECT
    COALESCE(e.dataset, r.dataset) AS dataset,
    e.expected_files,
    COALESCE(r.registered_files, 0) AS registered_files,
    COALESCE(r.distinct_keys, 0) AS distinct_keys,
    e.expected_bytes,
    COALESCE(r.registered_bytes, 0) AS registered_bytes,
    CASE
        WHEN e.expected_files = r.registered_files
         AND r.registered_files = r.distinct_keys
         AND e.expected_bytes = r.registered_bytes
         AND r.invalid_metadata = 0
        THEN 'PASS' ELSE 'FAIL'
    END AS baseline_status
FROM expected AS e
FULL OUTER JOIN registered AS r ON e.dataset = r.dataset
ORDER BY dataset;
