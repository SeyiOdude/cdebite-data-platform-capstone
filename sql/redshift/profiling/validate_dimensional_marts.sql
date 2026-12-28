-- Read-only checkpoints against the dbt dev marts schema.
SELECT 'dim_customer_count' AS metric,CAST(COUNT(*) AS DECIMAL(28,4)) AS metric_value FROM dbt_dev_marts.dim_customer
UNION ALL SELECT 'dim_restaurant_count',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.dim_restaurant
UNION ALL SELECT 'dim_courier_count',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.dim_courier
UNION ALL SELECT 'dim_campaign_count',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.dim_campaign
UNION ALL SELECT 'dim_contract_count',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.dim_restaurant_contract
UNION ALL SELECT 'fact_orders',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_orders
UNION ALL SELECT 'fact_order_items',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_order_items
UNION ALL SELECT 'fact_payment_attempts',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_payment_attempts
UNION ALL SELECT 'fact_support_tickets',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_support_tickets
UNION ALL SELECT 'fact_courier_shifts',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_courier_shifts
UNION ALL SELECT 'fact_delivery_stages',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_delivery_stages
UNION ALL SELECT 'fact_customer_sessions',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_customer_sessions
UNION ALL SELECT 'fact_campaign_participation',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_campaign_participation
UNION ALL SELECT 'fact_courier_city_hour',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_courier_city_hour
UNION ALL SELECT 'unmatched_ticket_count',CAST(COUNT(*) AS DECIMAL(28,4)) FROM dbt_dev_marts.fact_support_tickets WHERE NOT has_matching_order
UNION ALL SELECT 'platform_revenue',CAST(platform_revenue AS DECIMAL(28,4)) FROM dbt_dev_marts.mart_finance_snapshot
UNION ALL SELECT 'known_scheduled_base_cost',CAST(known_scheduled_base_cost AS DECIMAL(28,4)) FROM dbt_dev_marts.mart_finance_snapshot
UNION ALL SELECT 'matched_approved_refunds',CAST(matched_approved_refunds AS DECIMAL(28,4)) FROM dbt_dev_marts.mart_finance_snapshot
UNION ALL SELECT 'unmatched_approved_refunds',CAST(unmatched_approved_refunds AS DECIMAL(28,4)) FROM dbt_dev_marts.mart_finance_snapshot
UNION ALL SELECT 'estimated_contribution',estimated_contribution_after_known_capacity_and_refunds FROM dbt_dev_marts.mart_finance_snapshot
UNION ALL SELECT 'campaign_mature_participation_pairs',CAST(COALESCE(SUM(mature_customers),0) AS DECIMAL(28,4)) FROM dbt_dev_marts.mart_campaign_retention
UNION ALL SELECT 'funnel_verified_order_sessions',CAST(verified_order_sessions AS DECIMAL(28,4)) FROM dbt_dev_marts.mart_session_funnel WHERE report_scope='all_snapshot'
ORDER BY metric;
