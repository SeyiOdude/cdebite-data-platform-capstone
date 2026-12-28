-- Grain: order placement date + restaurant city + cuisine. Not a GL or partial-period P&L.
-- Distinct customers are nonadditive. Allocated direct cost is an estimate; unallocated
-- shift and orphan refund cost live in the separate available-snapshot finance mart.
SELECT order_date,restaurant_city_key,cuisine_key,
    COUNT(*) AS placed_orders,COUNT(DISTINCT user_id) AS distinct_customers,
    COUNT(CASE WHEN order_status='delivered' THEN 1 END) AS delivered_orders,
    COUNT(CASE WHEN order_status='cancelled' THEN 1 END) AS cancelled_orders,
    COUNT(CASE WHEN revenue_status='eligible' THEN 1 END) AS revenue_eligible_orders,
    COUNT(CASE WHEN platform_revenue IS NULL THEN 1 END) AS unresolved_revenue_orders,
    COUNT(CASE WHEN observed_courier_base_cost IS NULL THEN 1 END) AS orders_without_allocated_cost,
    SUM(total_amount) AS recorded_order_value,
    SUM(platform_revenue) AS known_platform_revenue,
    SUM(approved_refund_amount) AS matched_approved_refunds,
    SUM(observed_courier_base_cost) AS observed_courier_base_cost,
    SUM(contribution_after_known_direct_costs) AS estimated_contribution_after_known_direct_costs,
    COUNT(placed_to_delivery_seconds) AS measured_delivery_orders,
    SUM(placed_to_delivery_seconds) AS measured_delivery_duration_seconds,
    AVG(CAST(placed_to_delivery_seconds AS DECIMAL(18,4))) AS avg_measured_delivery_seconds
FROM {{ ref('fact_orders') }}
GROUP BY order_date,restaurant_city_key,cuisine_key
