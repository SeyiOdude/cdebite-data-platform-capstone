-- Grain: (user_id, session_id). Never collapse different customers sharing a session_id.
-- Duration is elapsed first to last telemetry event, not active time.
-- Invalid identity events cannot be attributed to a session; retained in staging and audited.
WITH session_counts AS (
    SELECT user_id,session_id,
        MIN(event_timestamp) AS first_event_at,MAX(event_timestamp) AS last_event_at,
        COUNT(*) AS event_count,COUNT(DISTINCT event_id) AS distinct_event_count,
        COUNT(CASE WHEN event_timestamp IS NULL THEN 1 END) AS missing_timestamp_events,
        COUNT(DISTINCT device_platform) AS platform_count,
        CASE WHEN COUNT(DISTINCT device_platform)=1 THEN MIN(device_platform) END AS platform_single,
        COUNT(DISTINCT city) AS city_count,
        CASE WHEN COUNT(DISTINCT city)=1 THEN MIN(city) END AS city_single,
        COUNT(CASE WHEN event_name='app_opened' THEN 1 END) AS open_event_count,
        COUNT(CASE WHEN event_name='restaurant_viewed' THEN 1 END) AS view_event_count,
        COUNT(CASE WHEN event_name='item_added' THEN 1 END) AS item_event_count,
        COUNT(CASE WHEN event_name='checkout_started' THEN 1 END) AS checkout_event_count,
        COUNT(CASE WHEN event_name='order_placed' THEN 1 END) AS order_event_count
    FROM {{ ref('stg_app_events') }}
    WHERE user_id IS NOT NULL AND session_id IS NOT NULL
    GROUP BY user_id,session_id
)
SELECT *,
    CAST(first_event_at AS DATE) AS session_date,
    DATEDIFF(second,first_event_at,last_event_at) AS observed_session_seconds,
    CASE WHEN platform_count=0 THEN 'unknown' WHEN platform_count>1 THEN 'mixed'
         ELSE platform_single END AS platform_group,
    CASE WHEN city_count=0 THEN 'unknown' WHEN city_count>1 THEN 'mixed'
         ELSE city_single END AS city_group
FROM session_counts
