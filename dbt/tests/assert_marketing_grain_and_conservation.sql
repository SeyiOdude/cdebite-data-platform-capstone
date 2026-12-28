WITH staged_orders AS (
    SELECT COUNT(*) AS n FROM {{ ref('stg_orders') }}
),
promo_orders AS (
    SELECT COUNT(*) AS n,COUNT(DISTINCT order_id) AS distinct_n
    FROM {{ ref('int_order_promotion_attribution') }}
),
hist_orders AS (
    SELECT COUNT(*) AS n,COUNT(DISTINCT order_id) AS distinct_n
    FROM {{ ref('int_customer_order_history') }}
),
valid_events AS (
    SELECT COUNT(*) AS n FROM {{ ref('stg_app_events') }}
    WHERE user_id IS NOT NULL AND session_id IS NOT NULL
),
session_counts AS (
    SELECT COUNT(*) AS n,COALESCE(SUM(event_count),0) AS event_n
    FROM {{ ref('int_customer_sessions') }}
),
funnel_counts AS (
    SELECT COUNT(*) AS n FROM {{ ref('int_session_funnel') }}
),
campaign_pairs AS (
    SELECT user_id,attributed_campaign_promo_id
    FROM {{ ref('int_customer_order_history') }}
    WHERE is_qualifying_purchase AND attributed_campaign_promo_id IS NOT NULL
    GROUP BY user_id,attributed_campaign_promo_id
),
participation_count AS (
    SELECT COUNT(*) AS n FROM {{ ref('int_customer_campaign_participation') }}
),
campaign_totals AS (
    SELECT COALESCE(SUM(distinct_participating_customers),0) AS n
    FROM {{ ref('int_campaign_retention') }}
)
SELECT 'order_grain' AS failed_check
FROM staged_orders o CROSS JOIN promo_orders p CROSS JOIN hist_orders h
WHERE o.n<>p.n OR p.n<>p.distinct_n OR o.n<>h.n OR h.n<>h.distinct_n
UNION ALL
SELECT 'event_session_conservation' FROM valid_events e CROSS JOIN session_counts s CROSS JOIN funnel_counts f
WHERE e.n<>s.event_n OR s.n<>f.n
UNION ALL
SELECT 'session_duplicate' FROM {{ ref('int_customer_sessions') }}
GROUP BY user_id,session_id HAVING COUNT(*)<>1
UNION ALL
SELECT 'funnel_duplicate' FROM {{ ref('int_session_funnel') }}
GROUP BY user_id,session_id HAVING COUNT(*)<>1
UNION ALL
SELECT 'participant_duplicate' FROM {{ ref('int_customer_campaign_participation') }}
GROUP BY user_id,campaign_promo_id HAVING COUNT(*)<>1
UNION ALL
SELECT 'participant_count' FROM participation_count p CROSS JOIN campaign_totals c
WHERE p.n<>c.n OR p.n<>(SELECT COUNT(*) FROM campaign_pairs)
UNION ALL
SELECT 'cohort_grain' FROM {{ ref('int_campaign_retention') }}
GROUP BY campaign_promo_id,cohort_date,customer_type HAVING COUNT(*)<>1
