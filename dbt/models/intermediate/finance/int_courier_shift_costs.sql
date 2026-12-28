-- Grain: one row per scheduled shift, not time-clock/payroll evidence.
-- Monetary amounts assume a common reporting currency with source orders.
WITH classified AS (
    SELECT s.*,
        CASE WHEN shift_start_ts IS NOT NULL AND shift_end_ts IS NOT NULL
                  AND shift_end_ts > shift_start_ts
                  AND courier_id IS NOT NULL
            THEN DATEDIFF(second, shift_start_ts, shift_end_ts) END AS scheduled_seconds,
        CASE WHEN base_hourly_rate >= 0 THEN base_hourly_rate END AS valid_hourly_rate
    FROM {{ ref('stg_courier_shifts_incentives') }} AS s
)
SELECT *,
    CASE WHEN scheduled_seconds IS NOT NULL AND valid_hourly_rate IS NOT NULL
        THEN CAST(scheduled_seconds * valid_hourly_rate / 3600.0 AS DECIMAL(28,6))
    END AS scheduled_base_cost,
    CASE WHEN scheduled_seconds IS NULL OR valid_hourly_rate IS NULL
        THEN 'invalid_shift' ELSE 'estimated_from_schedule' END AS shift_cost_status
FROM classified
