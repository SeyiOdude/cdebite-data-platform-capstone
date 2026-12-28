-- Group repeated receipts of the same event observation; conflicting observations remain visible.
SELECT
    NULLIF(TRIM(event_id), '') AS event_id,
    NULLIF(TRIM(session_id), '') AS session_id,
    NULLIF(TRIM(user_id), '') AS user_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    NULLIF(TRIM(restaurant_id), '') AS restaurant_id,
    NULLIF(TRIM(promo_code), '') AS promo_code,
    LOWER(NULLIF(TRIM(event_name), '')) AS event_name,
    event_timestamp,
    MIN(ingested_at) AS ingested_at,
    MAX(ingested_at) AS last_ingested_at,
    COUNT(*) AS receipt_count,
    LOWER(NULLIF(TRIM(device_platform), '')) AS device_platform,
    NULLIF(TRIM(app_version), '') AS app_version,
    NULLIF(TRIM(city), '') AS city,
    NULLIF(TRIM(event_properties), '') AS event_properties
FROM {{ source('telemetry', 'app_events') }} raw_event
GROUP BY raw_event.event_id,raw_event.session_id,raw_event.user_id,raw_event.order_id,raw_event.restaurant_id,raw_event.promo_code,raw_event.event_name,raw_event.event_timestamp,raw_event.device_platform,raw_event.app_version,raw_event.city,raw_event.event_properties
