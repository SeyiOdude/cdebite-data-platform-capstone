-- Identify which source fields change between observations sharing a ping_id.
-- Count NULL versus non-NULL as a difference. Do not select a canonical row.
-- Output aggregate counts only; no individual courier locations are exposed.
WITH field_changes AS (
    SELECT
        ping_id,
        CASE WHEN COUNT(DISTINCT courier_id) > 1
                   OR (COUNT(courier_id) > 0 AND COUNT(courier_id) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_courier_id,
        CASE WHEN COUNT(DISTINCT order_id) > 1
                   OR (COUNT(order_id) > 0 AND COUNT(order_id) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_order_id,
        CASE WHEN COUNT(DISTINCT ping_timestamp) > 1
                   OR (COUNT(ping_timestamp) > 0 AND COUNT(ping_timestamp) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_ping_timestamp,
        CASE WHEN COUNT(DISTINCT received_at) > 1
                   OR (COUNT(received_at) > 0 AND COUNT(received_at) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_received_at,
        CASE WHEN COUNT(DISTINCT latitude) > 1
                   OR (COUNT(latitude) > 0 AND COUNT(latitude) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_latitude,
        CASE WHEN COUNT(DISTINCT longitude) > 1
                   OR (COUNT(longitude) > 0 AND COUNT(longitude) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_longitude,
        CASE WHEN COUNT(DISTINCT speed_kmh) > 1
                   OR (COUNT(speed_kmh) > 0 AND COUNT(speed_kmh) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_speed_kmh,
        CASE WHEN COUNT(DISTINCT heading_deg) > 1
                   OR (COUNT(heading_deg) > 0 AND COUNT(heading_deg) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_heading_deg,
        CASE WHEN COUNT(DISTINCT accuracy_m) > 1
                   OR (COUNT(accuracy_m) > 0 AND COUNT(accuracy_m) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_accuracy_m,
        CASE WHEN COUNT(DISTINCT courier_status) > 1
                   OR (COUNT(courier_status) > 0 AND COUNT(courier_status) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_courier_status,
        CASE WHEN COUNT(DISTINCT battery_pct) > 1
                   OR (COUNT(battery_pct) > 0 AND COUNT(battery_pct) < COUNT(*))
             THEN 1 ELSE 0 END AS changed_battery_pct
    FROM raw_data.driver_gps_pings
    WHERE ping_id IS NOT NULL
    GROUP BY ping_id
    HAVING COUNT(*) > 1
),

classified AS (
    SELECT
        *,
        CASE WHEN changed_courier_id
                 + changed_order_id
                 + changed_ping_timestamp
                 + changed_latitude
                 + changed_longitude
                 + changed_speed_kmh
                 + changed_heading_deg
                 + changed_accuracy_m
                 + changed_courier_status
                 + changed_battery_pct > 0
             THEN 1 ELSE 0 END AS observation_changed
    FROM field_changes
),

summary AS (
    SELECT
        COUNT(*) AS repeated_ids,
        COUNT(CASE WHEN changed_received_at = 1 AND observation_changed = 0
                   THEN 1 END) AS receipt_only,
        COUNT(CASE WHEN observation_changed = 1 THEN 1 END) AS observation_conflict,
        COUNT(CASE WHEN changed_received_at = 0 AND observation_changed = 0
                   THEN 1 END) AS identical_ids,
        COUNT(CASE WHEN changed_courier_id = 1 THEN 1 END) AS courier_id,
        COUNT(CASE WHEN changed_order_id = 1 THEN 1 END) AS order_id,
        COUNT(CASE WHEN changed_ping_timestamp = 1 THEN 1 END) AS ping_timestamp,
        COUNT(CASE WHEN changed_received_at = 1 THEN 1 END) AS received_at,
        COUNT(CASE WHEN changed_latitude = 1 THEN 1 END) AS latitude,
        COUNT(CASE WHEN changed_longitude = 1 THEN 1 END) AS longitude,
        COUNT(CASE WHEN changed_speed_kmh = 1 THEN 1 END) AS speed_kmh,
        COUNT(CASE WHEN changed_heading_deg = 1 THEN 1 END) AS heading_deg,
        COUNT(CASE WHEN changed_accuracy_m = 1 THEN 1 END) AS accuracy_m,
        COUNT(CASE WHEN changed_courier_status = 1 THEN 1 END) AS courier_status,
        COUNT(CASE WHEN changed_battery_pct = 1 THEN 1 END) AS battery_pct
    FROM classified
)

SELECT '01 repeated_ping_ids' AS metric, repeated_ids AS affected_ids FROM summary
UNION ALL SELECT '02 only_received_at_changed', receipt_only FROM summary
UNION ALL SELECT '03 observation_fields_changed', observation_conflict FROM summary
UNION ALL SELECT '04 no_fields_changed', identical_ids FROM summary
UNION ALL SELECT '05 courier_id_changed', courier_id FROM summary
UNION ALL SELECT '06 order_id_changed', order_id FROM summary
UNION ALL SELECT '07 ping_timestamp_changed', ping_timestamp FROM summary
UNION ALL SELECT '08 received_at_changed', received_at FROM summary
UNION ALL SELECT '09 latitude_changed', latitude FROM summary
UNION ALL SELECT '10 longitude_changed', longitude FROM summary
UNION ALL SELECT '11 speed_kmh_changed', speed_kmh FROM summary
UNION ALL SELECT '12 heading_deg_changed', heading_deg FROM summary
UNION ALL SELECT '13 accuracy_m_changed', accuracy_m FROM summary
UNION ALL SELECT '14 courier_status_changed', courier_status FROM summary
UNION ALL SELECT '15 battery_pct_changed', battery_pct FROM summary
ORDER BY metric;
