-- Read-only, aggregate capstone verification. Dev schemas only.
-- No row-level identifiers, location coordinates or customer records are returned.
-- NULL denominators deliberately return NULL. Money is in provisional source units.
-- The original capstone data must be authorised and validated before executing.
WITH orders AS (
    SELECT COUNT(*) AS n,
           COUNT(CASE WHEN order_status = 'delivered' THEN 1 END) AS delivered,
           COUNT(CASE WHEN order_status = 'cancelled' THEN 1 END) AS cancelled,
           COUNT(placed_to_delivery_seconds) AS measured,
           SUM(placed_to_delivery_seconds) AS duration_seconds
    FROM dbt_dev_marts.fact_orders
), stages AS (
    SELECT COUNT(*) AS n,
           COUNT(duration_seconds) AS measured,
           COUNT(CASE WHEN benchmark_status IN
               ('above_historical_p90','within_historical_p90') THEN 1 END) AS scored,
           COUNT(CASE WHEN benchmark_status = 'above_historical_p90' THEN 1 END) AS above_p90
    FROM dbt_dev_marts.fact_delivery_stages
), campaign AS (
    -- These are customer-campaign pairs, not unique global customers.
    SELECT COALESCE(SUM(distinct_participating_customers),0) AS pairs,
           COALESCE(SUM(mature_customers),0) AS mature_pairs,
           COALESCE(SUM(mature_repeat_customers),0) AS mature_repeat_pairs,
           COALESCE(SUM(mature_non_discounted_repeat_customers),0) AS mature_nondiscount_pairs
    FROM dbt_dev_marts.mart_campaign_retention
), finance AS (
    SELECT * FROM dbt_dev_marts.mart_finance_snapshot
), funnel AS (
    SELECT * FROM dbt_dev_marts.mart_session_funnel WHERE report_scope = 'all_snapshot'
)
SELECT 'orders_total' AS metric, CAST(n AS DECIMAL(28,6)) AS metric_value, 'orders' AS unit FROM orders
UNION ALL SELECT 'orders_delivered', CAST(delivered AS DECIMAL(28,6)), 'orders' FROM orders
UNION ALL SELECT 'orders_cancelled', CAST(cancelled AS DECIMAL(28,6)), 'orders' FROM orders
UNION ALL SELECT 'cancellation_rate', CAST(cancelled*1.0/NULLIF(n,0) AS DECIMAL(28,6)), 'fraction' FROM orders
UNION ALL SELECT 'measured_delivery_orders', CAST(measured AS DECIMAL(28,6)), 'orders' FROM orders
UNION ALL SELECT 'avg_measured_delivery_minutes', CAST(duration_seconds*1.0/NULLIF(measured,0)/60 AS DECIMAL(28,6)), 'minutes' FROM orders
UNION ALL SELECT 'lifecycle_stage_rows', CAST(n AS DECIMAL(28,6)), 'observations' FROM stages
UNION ALL SELECT 'measured_stage_rows', CAST(measured AS DECIMAL(28,6)), 'observations' FROM stages
UNION ALL SELECT 'scored_stage_rows', CAST(scored AS DECIMAL(28,6)), 'observations' FROM stages
UNION ALL SELECT 'above_p90_stage_rows', CAST(above_p90 AS DECIMAL(28,6)), 'observations' FROM stages
UNION ALL SELECT 'benchmark_coverage_of_measured', CAST(scored*1.0/NULLIF(measured,0) AS DECIMAL(28,6)), 'fraction' FROM stages
UNION ALL SELECT 'above_p90_rate_of_scored', CAST(above_p90*1.0/NULLIF(scored,0) AS DECIMAL(28,6)), 'fraction' FROM stages
UNION ALL SELECT 'finance_eligible_orders', CAST(eligible_order_count AS DECIMAL(28,6)), 'orders' FROM finance
UNION ALL SELECT 'finance_unresolved_revenue_orders', CAST(unresolved_revenue_orders AS DECIMAL(28,6)), 'orders' FROM finance
UNION ALL SELECT 'known_platform_revenue', CAST(platform_revenue AS DECIMAL(28,6)), 'source_units' FROM finance
UNION ALL SELECT 'known_approved_refunds_total', CAST(matched_approved_refunds+unmatched_approved_refunds AS DECIMAL(28,6)), 'source_units' FROM finance
UNION ALL SELECT 'known_scheduled_base_cost', CAST(known_scheduled_base_cost AS DECIMAL(28,6)), 'source_units' FROM finance
UNION ALL SELECT 'known_allocated_base_cost', CAST(allocated_base_cost AS DECIMAL(28,6)), 'source_units' FROM finance
UNION ALL SELECT 'known_unallocated_capacity_cost', CAST(unallocated_capacity_cost AS DECIMAL(28,6)), 'source_units' FROM finance
UNION ALL SELECT 'estimated_snapshot_contribution', CAST(estimated_contribution_after_known_capacity_and_refunds AS DECIMAL(28,6)), 'source_units' FROM finance
UNION ALL SELECT 'campaign_participation_pairs', CAST(pairs AS DECIMAL(28,6)), 'customer_campaign_pairs' FROM campaign
UNION ALL SELECT 'mature_campaign_pairs', CAST(mature_pairs AS DECIMAL(28,6)), 'customer_campaign_pairs' FROM campaign
UNION ALL SELECT 'mature_30_day_repeat_rate', CAST(mature_repeat_pairs*1.0/NULLIF(mature_pairs,0) AS DECIMAL(28,6)), 'fraction' FROM campaign
UNION ALL SELECT 'mature_30_day_non_discounted_repeat_rate', CAST(mature_nondiscount_pairs*1.0/NULLIF(mature_pairs,0) AS DECIMAL(28,6)), 'fraction' FROM campaign
UNION ALL SELECT 'session_pairs', CAST(distinct_customer_sessions AS DECIMAL(28,6)), 'customer_session_pairs' FROM funnel
UNION ALL SELECT 'opened_sessions', CAST(opened_sessions AS DECIMAL(28,6)), 'customer_session_pairs' FROM funnel
UNION ALL SELECT 'verified_order_sessions', CAST(verified_order_sessions AS DECIMAL(28,6)), 'customer_session_pairs' FROM funnel
UNION ALL SELECT 'open_to_verified_order_session_rate', CAST(open_to_verified_order_session_rate AS DECIMAL(28,6)), 'fraction' FROM funnel
ORDER BY metric;
