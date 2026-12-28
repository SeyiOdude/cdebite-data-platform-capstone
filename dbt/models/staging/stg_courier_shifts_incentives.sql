SELECT
    NULLIF(TRIM(shift_id), '') AS shift_id,
    NULLIF(TRIM(courier_id), '') AS courier_id,
    NULLIF(TRIM(city), '') AS city,
    LOWER(NULLIF(TRIM(vehicle_type), '')) AS vehicle_type,
    TRY_CAST(NULLIF(TRIM(shift_start_ts), '') AS timestamp) AS shift_start_ts,
    TRY_CAST(NULLIF(TRIM(shift_end_ts), '') AS timestamp) AS shift_end_ts,
    TRY_CAST(NULLIF(TRIM(base_hourly_rate), '') AS decimal(18,4)) AS base_hourly_rate,
    TRY_CAST(NULLIF(TRIM(peak_bonus_per_order), '') AS decimal(18,4)) AS peak_bonus_per_order
FROM {{ source('google_sheets', 'courier_shifts_incentives') }}
