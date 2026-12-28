-- Group repeated receptions only when the entire observation is identical.
-- Conflicting observations retain separate rows and fail the ping_id unique test.
WITH observations AS (
    SELECT
        ping_id,
        courier_id,
        order_id,
        ping_timestamp,
        latitude,
        longitude,
        speed_kmh,
        heading_deg,
        accuracy_m,
        courier_status,
        battery_pct,
        MIN(received_at) AS first_received_at,
        MAX(received_at) AS last_received_at,
        COUNT(*) AS receipt_count
    FROM {{ source('telemetry', 'driver_gps_pings') }}
    GROUP BY ping_id, courier_id, order_id, ping_timestamp, latitude, longitude, speed_kmh, heading_deg, accuracy_m, courier_status, battery_pct
)

SELECT
    NULLIF(TRIM(ping_id), '') AS ping_id,
    NULLIF(TRIM(courier_id), '') AS courier_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    ping_timestamp,
    first_received_at,
    last_received_at,
    receipt_count,
    latitude,
    longitude,
    speed_kmh,
    heading_deg AS heading_deg_raw,
    CASE
            WHEN heading_deg = 360 THEN 0.0
            WHEN heading_deg >= 0 AND heading_deg < 360 THEN heading_deg
        END AS heading_deg,
    CASE WHEN heading_deg < 0 OR heading_deg >= 360 THEN TRUE ELSE FALSE END AS is_heading_out_of_range,
    accuracy_m,
    LOWER(NULLIF(TRIM(courier_status), '')) AS courier_status,
    battery_pct
FROM observations
