-- Read-only reconciliation against the original static capstone snapshot.
-- Run only after all twelve dbt staging views have been created.
WITH counts AS (
    SELECT 'orders' AS dataset, 15500 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT order_id) AS distinct_ids
    FROM dbt_dev_staging.stg_orders
    UNION ALL
    SELECT 'order_items' AS dataset, 38754 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT order_item_id) AS distinct_ids
    FROM dbt_dev_staging.stg_order_items
    UNION ALL
    SELECT 'payments' AS dataset, 17327 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT payment_id) AS distinct_ids
    FROM dbt_dev_staging.stg_payments
    UNION ALL
    SELECT 'users' AS dataset, 2000 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT user_id) AS distinct_ids
    FROM dbt_dev_staging.stg_users
    UNION ALL
    SELECT 'restaurants' AS dataset, 120 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT restaurant_id) AS distinct_ids
    FROM dbt_dev_staging.stg_restaurants
    UNION ALL
    SELECT 'couriers' AS dataset, 150 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT courier_id) AS distinct_ids
    FROM dbt_dev_staging.stg_couriers
    UNION ALL
    SELECT 'courier_shifts_incentives' AS dataset, 3472 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT shift_id) AS distinct_ids
    FROM dbt_dev_staging.stg_courier_shifts_incentives
    UNION ALL
    SELECT 'marketing_campaigns_promos' AS dataset, 5 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT campaign_promo_id) AS distinct_ids
    FROM dbt_dev_staging.stg_marketing_campaigns_promos
    UNION ALL
    SELECT 'restaurant_commission_contracts' AS dataset, 240 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT contract_id) AS distinct_ids
    FROM dbt_dev_staging.stg_restaurant_commission_contracts
    UNION ALL
    SELECT 'support_refunds_disputes' AS dataset, 662 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT ticket_id) AS distinct_ids
    FROM dbt_dev_staging.stg_support_refunds_disputes
    UNION ALL
    SELECT 'app_events' AS dataset, 77490 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT event_id) AS distinct_ids
    FROM dbt_dev_staging.stg_app_events
    UNION ALL
    SELECT 'driver_gps_pings' AS dataset, 79241 AS expected_rows, COUNT(*) AS actual_rows,
           COUNT(DISTINCT ping_id) AS distinct_ids
    FROM dbt_dev_staging.stg_driver_gps_pings
)
SELECT dataset, expected_rows, actual_rows, distinct_ids,
       CASE WHEN actual_rows = expected_rows AND distinct_ids = expected_rows THEN 'PASS' ELSE 'FAIL' END AS status
FROM counts
ORDER BY dataset;
