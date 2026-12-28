-- Grain: one available-snapshot row and one row per session date.
-- Same dimensions and funnel rule as the validated intermediate, now from fact grain.
WITH summary_rows AS (
    SELECT 'all_snapshot' AS report_scope,CAST(NULL AS DATE) AS report_date,f.*
    FROM {{ ref('fact_customer_sessions') }} f
    UNION ALL
    SELECT 'daily',session_date,f.*
    FROM {{ ref('fact_customer_sessions') }} f WHERE session_date IS NOT NULL
),
stage_counts AS (
    SELECT report_scope,report_date,
        COUNT(*) AS distinct_customer_sessions,COUNT(DISTINCT user_id) AS distinct_customers,
        COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END) AS opened_sessions,
        COUNT(CASE WHEN viewed_at IS NOT NULL THEN 1 END) AS viewed_sessions,
        COUNT(CASE WHEN added_at IS NOT NULL THEN 1 END) AS item_sessions,
        COUNT(CASE WHEN checkout_at IS NOT NULL THEN 1 END) AS checkout_sessions,
        COUNT(CASE WHEN order_event_at IS NOT NULL THEN 1 END) AS ordered_event_sessions,
        COUNT(CASE WHEN verified_order_event_at IS NOT NULL THEN 1 END) AS verified_order_sessions,
        COUNT(DISTINCT CASE WHEN opened_at IS NOT NULL THEN user_id END) AS opened_customers,
        COUNT(DISTINCT CASE WHEN viewed_at IS NOT NULL THEN user_id END) AS viewed_customers,
        COUNT(DISTINCT CASE WHEN added_at IS NOT NULL THEN user_id END) AS item_customers,
        COUNT(DISTINCT CASE WHEN checkout_at IS NOT NULL THEN user_id END) AS checkout_customers,
        COUNT(DISTINCT CASE WHEN order_event_at IS NOT NULL THEN user_id END) AS ordered_event_customers,
        COUNT(DISTINCT CASE WHEN verified_order_event_at IS NOT NULL THEN user_id END) AS verified_order_customers
    FROM summary_rows GROUP BY report_scope,report_date
)
SELECT *,
    CASE WHEN report_scope='all_snapshot' THEN 'all_snapshot' ELSE 'day:' || CAST(report_date AS VARCHAR(10)) END AS summary_key,
    CAST(ordered_event_sessions*1.0/NULLIF(opened_sessions,0) AS DECIMAL(18,6)) AS open_to_order_event_session_rate,
    CAST(verified_order_sessions*1.0/NULLIF(opened_sessions,0) AS DECIMAL(18,6)) AS open_to_verified_order_session_rate,
    CAST(ordered_event_customers*1.0/NULLIF(opened_customers,0) AS DECIMAL(18,6)) AS open_to_order_event_customer_rate
FROM stage_counts
