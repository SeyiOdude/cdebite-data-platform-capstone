-- Read-only aggregate diagnostics. Dev schema defaults; adjust only if target differs.
SELECT 'order_attribution_grain' AS metric, CAST(COUNT(*) AS DECIMAL(28,4)) AS metric_value
FROM dbt_dev_intermediate.int_order_promotion_attribution
UNION ALL
SELECT 'promotion_status:' || attribution_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_order_promotion_attribution GROUP BY attribution_status
UNION ALL
SELECT 'purchase_status:' || purchase_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_order_history GROUP BY purchase_status
UNION ALL
SELECT 'unique_qualifying_customers', CAST(COUNT(DISTINCT user_id) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_order_history WHERE is_qualifying_purchase
UNION ALL
SELECT 'campaign_participation_pairs', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_campaign_participation
UNION ALL
SELECT 'campaign_participation_distinct_customers', CAST(COUNT(DISTINCT user_id) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_campaign_participation
UNION ALL
SELECT 'mature_campaign_participation_pairs', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_campaign_participation WHERE has_full_30_day_window
UNION ALL
SELECT 'incomplete_campaign_participation_pairs', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_campaign_participation WHERE NOT has_full_30_day_window
UNION ALL
SELECT 'observed_repeat_campaign_participation_pairs', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_campaign_participation WHERE observed_repeat_customer
UNION ALL
SELECT 'observed_nondiscount_repeat_campaign_pairs', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_campaign_participation WHERE observed_non_discounted_repeat_customer
UNION ALL
SELECT 'staged_app_events', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_staging.stg_app_events
UNION ALL
SELECT 'invalid_session_identity_events', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_staging.stg_app_events WHERE user_id IS NULL OR session_id IS NULL
UNION ALL
SELECT 'session_event_count', CAST(COALESCE(SUM(event_count),0) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_sessions
UNION ALL
SELECT 'distinct_customer_sessions', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_sessions
UNION ALL
SELECT 'distinct_session_ids', CAST(COUNT(DISTINCT session_id) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_sessions
UNION ALL
SELECT 'distinct_app_customers', CAST(COUNT(DISTINCT user_id) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_customer_sessions
UNION ALL
SELECT 'funnel_status:' || funnel_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel GROUP BY funnel_status
UNION ALL
SELECT 'funnel:opened_sessions', CAST(opened_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
UNION ALL
SELECT 'funnel:viewed_sessions', CAST(viewed_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
UNION ALL
SELECT 'funnel:item_sessions', CAST(item_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
UNION ALL
SELECT 'funnel:checkout_sessions', CAST(checkout_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
UNION ALL
SELECT 'funnel:ordered_event_sessions', CAST(ordered_event_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
UNION ALL
SELECT 'funnel:verified_order_sessions', CAST(verified_order_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
UNION ALL
SELECT 'funnel:order_event_sequence_gap_sessions', CAST(order_event_sequence_gap_sessions AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_session_funnel_summary WHERE report_scope='all_snapshot'
ORDER BY metric;
