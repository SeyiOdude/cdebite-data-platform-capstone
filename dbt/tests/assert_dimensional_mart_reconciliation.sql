-- Finance snapshot must reproduce intermediate calculation, with no shift/refund duplication.
SELECT 'finance_snapshot' AS failed_check
FROM {{ ref('mart_finance_snapshot') }} m CROSS JOIN {{ ref('int_business_contribution_summary') }} i
WHERE m.order_count<>i.order_count
 OR (m.platform_revenue IS NULL AND i.recognized_platform_revenue IS NOT NULL)
 OR (m.platform_revenue IS NOT NULL AND i.recognized_platform_revenue IS NULL)
 OR (m.estimated_contribution_after_known_capacity_and_refunds IS NULL AND i.estimated_contribution_after_known_capacity_and_refunds IS NOT NULL)
 OR (m.estimated_contribution_after_known_capacity_and_refunds IS NOT NULL AND i.estimated_contribution_after_known_capacity_and_refunds IS NULL)
 OR ABS(m.platform_revenue-i.recognized_platform_revenue)>0.01
 OR ABS(m.known_scheduled_base_cost-i.known_scheduled_base_cost)>0.01
 OR ABS(m.matched_approved_refunds-i.matched_approved_refund_cost)>0.01
 OR ABS(m.unmatched_approved_refunds-i.unmatched_approved_refund_cost)>0.01
 OR ABS(m.estimated_contribution_after_known_capacity_and_refunds-i.estimated_contribution_after_known_capacity_and_refunds)>0.01
UNION ALL
SELECT 'order_daily_grain'
FROM {{ ref('mart_order_daily') }} GROUP BY order_date,restaurant_city_key,cuisine_key HAVING COUNT(*)<>1
UNION ALL
SELECT 'delivery_daily_grain'
FROM {{ ref('mart_delivery_stage_daily') }} GROUP BY order_date,restaurant_city_key,cuisine_key,stage_name HAVING COUNT(*)<>1
UNION ALL
SELECT 'campaign_grain'
FROM {{ ref('mart_campaign_retention') }} GROUP BY campaign_promo_id,cohort_date,customer_type HAVING COUNT(*)<>1
UNION ALL
SELECT 'order_daily_conservation'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT SUM(placed_orders) FROM {{ ref('mart_order_daily') }})<>(SELECT COUNT(*) FROM {{ ref('fact_orders') }})
UNION ALL
SELECT 'delivery_daily_conservation'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT SUM(stage_rows) FROM {{ ref('mart_delivery_stage_daily') }})<>(SELECT COUNT(*) FROM {{ ref('fact_delivery_stages') }})
UNION ALL
SELECT 'campaign_count_conservation'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COALESCE(SUM(distinct_participating_customers),0) FROM {{ ref('mart_campaign_retention') }})
    <>(SELECT COUNT(*) FROM {{ ref('fact_campaign_participation') }})
UNION ALL
SELECT 'funnel_snapshot_conservation'
FROM {{ ref('mart_session_funnel') }} m
JOIN {{ ref('int_session_funnel_summary') }} i ON m.summary_key=i.summary_key
WHERE m.distinct_customer_sessions<>i.distinct_customer_sessions OR m.distinct_customers<>i.distinct_customers
 OR m.verified_order_sessions<>i.verified_order_sessions OR m.ordered_event_sessions<>i.ordered_event_sessions

UNION ALL
SELECT 'funnel_scope_conservation' FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('mart_session_funnel') }})<>(SELECT COUNT(*) FROM {{ ref('int_session_funnel_summary') }})
