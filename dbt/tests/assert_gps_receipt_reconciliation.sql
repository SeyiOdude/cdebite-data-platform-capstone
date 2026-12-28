-- Grouping receptions must not lose any raw GPS rows.
WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ source('telemetry', 'driver_gps_pings') }}) AS raw_receipts,
        (SELECT COALESCE(SUM(receipt_count), 0) FROM {{ ref('stg_driver_gps_pings') }}) AS grouped_receipts
)
SELECT *
FROM counts
WHERE raw_receipts <> grouped_receipts
