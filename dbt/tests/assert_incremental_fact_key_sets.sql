-- Stable-key merge is not a delete strategy. Fail if a target has stale keys
-- or if candidate keys are missing. Snapshot-derived facts remain full rebuilds.
SELECT 'orders_target_only' AS failed_check
FROM {{ ref('fact_orders') }} f LEFT JOIN {{ ref('stg_orders') }} s ON f.order_id=s.order_id
WHERE s.order_id IS NULL
UNION ALL
SELECT 'orders_missing_target'
FROM {{ ref('stg_orders') }} s LEFT JOIN {{ ref('fact_orders') }} f ON s.order_id=f.order_id
WHERE f.order_id IS NULL
UNION ALL
SELECT 'payments_target_only'
FROM {{ ref('fact_payment_attempts') }} f LEFT JOIN {{ ref('stg_payments') }} s ON f.payment_id=s.payment_id
WHERE s.payment_id IS NULL
UNION ALL
SELECT 'payments_missing_target'
FROM {{ ref('stg_payments') }} s LEFT JOIN {{ ref('fact_payment_attempts') }} f ON s.payment_id=f.payment_id
WHERE f.payment_id IS NULL
UNION ALL
SELECT 'sessions_target_only'
FROM {{ ref('fact_customer_sessions') }} f LEFT JOIN {{ ref('int_session_funnel') }} s
 ON f.user_id=s.user_id AND f.session_id=s.session_id WHERE s.user_id IS NULL
UNION ALL
SELECT 'sessions_missing_target'
FROM {{ ref('int_session_funnel') }} s LEFT JOIN {{ ref('fact_customer_sessions') }} f
 ON f.user_id=s.user_id AND f.session_id=s.session_id WHERE f.user_id IS NULL
