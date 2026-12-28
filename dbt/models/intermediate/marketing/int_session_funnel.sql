-- Grain: user_id + session_id. Strictly chronological within-session progression.
-- Use actual event timestamps, not ingestion arrival order. Tied timestamps do not
-- establish order: do not manufacture sequence with event ID. Repeated events are allowed.
WITH opened AS (
    SELECT s.user_id,s.session_id,MIN(e.event_timestamp) AS opened_at
    FROM {{ ref('int_customer_sessions') }} s
    LEFT JOIN {{ ref('stg_app_events') }} e ON s.user_id=e.user_id AND s.session_id=e.session_id
        AND e.event_name='app_opened'
    GROUP BY s.user_id,s.session_id
),
viewed AS (
    SELECT a.user_id,a.session_id,a.opened_at,MIN(e.event_timestamp) AS viewed_at
    FROM opened a
    LEFT JOIN {{ ref('stg_app_events') }} e ON a.user_id=e.user_id AND a.session_id=e.session_id
        AND e.event_name='restaurant_viewed' AND e.event_timestamp>a.opened_at
    GROUP BY a.user_id,a.session_id,a.opened_at
),
added AS (
    SELECT a.user_id,a.session_id,a.opened_at,a.viewed_at,MIN(e.event_timestamp) AS added_at
    FROM viewed a
    LEFT JOIN {{ ref('stg_app_events') }} e ON a.user_id=e.user_id AND a.session_id=e.session_id
        AND e.event_name='item_added' AND e.event_timestamp>a.viewed_at
    GROUP BY a.user_id,a.session_id,a.opened_at,a.viewed_at
),
checkout_events AS (
    SELECT a.user_id,a.session_id,a.opened_at,a.viewed_at,a.added_at,MIN(e.event_timestamp) AS checkout_at
    FROM added a
    LEFT JOIN {{ ref('stg_app_events') }} e ON a.user_id=e.user_id AND a.session_id=e.session_id
        AND e.event_name='checkout_started' AND e.event_timestamp>a.added_at
    GROUP BY a.user_id,a.session_id,a.opened_at,a.viewed_at,a.added_at
),
order_events AS (
    SELECT a.user_id,a.session_id,a.opened_at,a.viewed_at,a.added_at,a.checkout_at,
        MIN(e.event_timestamp) AS order_event_at,
        MIN(CASE WHEN o.order_id IS NOT NULL THEN e.event_timestamp END) AS verified_order_event_at,
        COUNT(DISTINCT o.order_id) AS linked_transaction_order_count
    FROM checkout_events a
    LEFT JOIN {{ ref('stg_app_events') }} e ON a.user_id=e.user_id AND a.session_id=e.session_id
        AND e.event_name='order_placed' AND e.event_timestamp>a.checkout_at
    LEFT JOIN {{ ref('stg_orders') }} o ON e.order_id=o.order_id AND e.user_id=o.user_id
    GROUP BY a.user_id,a.session_id,a.opened_at,a.viewed_at,a.added_at,a.checkout_at
)
SELECT s.*,e.opened_at,e.viewed_at,e.added_at,e.checkout_at,e.order_event_at,e.verified_order_event_at,
    e.linked_transaction_order_count,
    DATEDIFF(second,e.opened_at,e.order_event_at) AS open_to_order_elapsed_seconds,
    CASE
        WHEN e.order_event_at IS NOT NULL AND e.verified_order_event_at IS NOT NULL THEN 'ordered_with_transaction_link'
        WHEN e.order_event_at IS NOT NULL THEN 'ordered_event_unverified'
        WHEN s.order_event_count>0 THEN 'order_event_without_complete_sequence'
        WHEN e.opened_at IS NULL THEN 'missing_or_unordered_open'
        WHEN e.viewed_at IS NULL AND (s.view_event_count>0 OR s.item_event_count>0 OR s.checkout_event_count>0) THEN 'view_sequence_gap'
        WHEN e.viewed_at IS NULL THEN 'observed_stop_after_open'
        WHEN e.added_at IS NULL AND (s.item_event_count>0 OR s.checkout_event_count>0) THEN 'item_sequence_gap'
        WHEN e.added_at IS NULL THEN 'observed_stop_after_view'
        WHEN e.checkout_at IS NULL AND s.checkout_event_count>0 THEN 'checkout_sequence_gap'
        WHEN e.checkout_at IS NULL THEN 'observed_stop_after_item'
        ELSE 'observed_stop_after_checkout'
    END AS funnel_status
FROM {{ ref('int_customer_sessions') }} s
JOIN order_events e ON s.user_id=e.user_id AND s.session_id=e.session_id
