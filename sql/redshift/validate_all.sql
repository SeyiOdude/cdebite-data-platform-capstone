-- Reconcile all twelve raw tables only after all initial loads finish.
-- Counts refer to the original inspected S3 baseline, not the live sources.
-- PASS means row counts match; it does not prove every value is identical.
WITH metrics AS (
SELECT
    'couriers' AS dataset,
    150 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT courier_id) AS distinct_ids,
    COUNT(*) - COUNT(courier_id) AS null_ids,
    COUNT(courier_id) - COUNT(DISTINCT courier_id) AS repeated_nonnull_ids
FROM raw_data.couriers
UNION ALL
SELECT
    'order_items' AS dataset,
    38756 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT order_item_id) AS distinct_ids,
    COUNT(*) - COUNT(order_item_id) AS null_ids,
    COUNT(order_item_id) - COUNT(DISTINCT order_item_id) AS repeated_nonnull_ids
FROM raw_data.order_items
UNION ALL
SELECT
    'orders' AS dataset,
    15500 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT order_id) AS distinct_ids,
    COUNT(*) - COUNT(order_id) AS null_ids,
    COUNT(order_id) - COUNT(DISTINCT order_id) AS repeated_nonnull_ids
FROM raw_data.orders
UNION ALL
SELECT
    'payments' AS dataset,
    17329 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT payment_id) AS distinct_ids,
    COUNT(*) - COUNT(payment_id) AS null_ids,
    COUNT(payment_id) - COUNT(DISTINCT payment_id) AS repeated_nonnull_ids
FROM raw_data.payments
UNION ALL
SELECT
    'restaurants' AS dataset,
    241 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT restaurant_id) AS distinct_ids,
    COUNT(*) - COUNT(restaurant_id) AS null_ids,
    COUNT(restaurant_id) - COUNT(DISTINCT restaurant_id) AS repeated_nonnull_ids
FROM raw_data.restaurants
UNION ALL
SELECT
    'users' AS dataset,
    2002 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT user_id) AS distinct_ids,
    COUNT(*) - COUNT(user_id) AS null_ids,
    COUNT(user_id) - COUNT(DISTINCT user_id) AS repeated_nonnull_ids
FROM raw_data.users
UNION ALL
SELECT
    'courier_shifts_incentives' AS dataset,
    3472 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT shift_id) AS distinct_ids,
    COUNT(*) - COUNT(shift_id) AS null_ids,
    COUNT(shift_id) - COUNT(DISTINCT shift_id) AS repeated_nonnull_ids
FROM raw_data.courier_shifts_incentives
UNION ALL
SELECT
    'marketing_campaigns_promos' AS dataset,
    5 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT campaign_promo_id) AS distinct_ids,
    COUNT(*) - COUNT(campaign_promo_id) AS null_ids,
    COUNT(campaign_promo_id) - COUNT(DISTINCT campaign_promo_id) AS repeated_nonnull_ids
FROM raw_data.marketing_campaigns_promos
UNION ALL
SELECT
    'restaurant_commission_contracts' AS dataset,
    240 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT contract_id) AS distinct_ids,
    COUNT(*) - COUNT(contract_id) AS null_ids,
    COUNT(contract_id) - COUNT(DISTINCT contract_id) AS repeated_nonnull_ids
FROM raw_data.restaurant_commission_contracts
UNION ALL
SELECT
    'support_refunds_disputes' AS dataset,
    662 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT ticket_id) AS distinct_ids,
    COUNT(*) - COUNT(ticket_id) AS null_ids,
    COUNT(ticket_id) - COUNT(DISTINCT ticket_id) AS repeated_nonnull_ids
FROM raw_data.support_refunds_disputes
UNION ALL
SELECT
    'app_events' AS dataset,
    77490 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT event_id) AS distinct_ids,
    COUNT(*) - COUNT(event_id) AS null_ids,
    COUNT(event_id) - COUNT(DISTINCT event_id) AS repeated_nonnull_ids
FROM raw_data.app_events
UNION ALL
SELECT
    'driver_gps_pings' AS dataset,
    80073 AS expected_rows,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT ping_id) AS distinct_ids,
    COUNT(*) - COUNT(ping_id) AS null_ids,
    COUNT(ping_id) - COUNT(DISTINCT ping_id) AS repeated_nonnull_ids
FROM raw_data.driver_gps_pings
)
SELECT
    dataset,
    expected_rows,
    total_rows,
    distinct_ids,
    null_ids,
    repeated_nonnull_ids,
    CASE WHEN total_rows = expected_rows THEN 'PASS' ELSE 'FAIL' END AS row_count_status
FROM metrics
ORDER BY dataset;
