-- Repeated app event receipts must be preserved in the staging receipt counts.
WITH counts AS (
    SELECT (SELECT COUNT(*) FROM {{ source('telemetry','app_events') }}) AS raw_receipts,
        (SELECT COALESCE(SUM(receipt_count),0) FROM {{ ref('stg_app_events') }}) AS staged_receipts
)
SELECT * FROM counts WHERE raw_receipts<>staged_receipts
