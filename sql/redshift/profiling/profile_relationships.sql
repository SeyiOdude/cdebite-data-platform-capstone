-- Raw row relationship coverage: keep missing keys separate from unmatched keys.
-- Parent key sets are DISTINCT to prevent raw duplicates from multiplying child rows.
-- Promo codes check existence only, not city/date eligibility.
-- NULL optional references are not necessarily errors.

WITH parent_keys AS (
    SELECT DISTINCT 'user_id' AS key_type, user_id AS key_value
    FROM raw_data.users
    WHERE NULLIF(TRIM(user_id), '') IS NOT NULL
    UNION ALL
    SELECT DISTINCT 'courier_id' AS key_type, courier_id AS key_value
    FROM raw_data.couriers
    WHERE NULLIF(TRIM(courier_id), '') IS NOT NULL
    UNION ALL
    SELECT DISTINCT 'restaurant_id' AS key_type, restaurant_id AS key_value
    FROM raw_data.restaurants
    WHERE NULLIF(TRIM(restaurant_id), '') IS NOT NULL
    UNION ALL
    SELECT DISTINCT 'promo_code' AS key_type, promo_code AS key_value
    FROM raw_data.marketing_campaigns_promos
    WHERE NULLIF(TRIM(promo_code), '') IS NOT NULL
    UNION ALL
    SELECT DISTINCT 'order_id' AS key_type, order_id AS key_value
    FROM raw_data.orders
    WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
),

child_keys AS (
    SELECT 'orders' AS child_table, key_type, key_value
    FROM (SELECT user_id, courier_id, restaurant_id, promo_code FROM raw_data.orders)
    UNPIVOT INCLUDE NULLS (key_value FOR key_type IN (user_id, courier_id, restaurant_id, promo_code))
    UNION ALL
    SELECT 'order_items' AS child_table, 'order_id' AS key_type, order_id AS key_value
    FROM raw_data.order_items
    UNION ALL
    SELECT 'payments' AS child_table, 'order_id' AS key_type, order_id AS key_value
    FROM raw_data.payments
    UNION ALL
    SELECT 'courier_shifts_incentives' AS child_table, 'courier_id' AS key_type, courier_id AS key_value
    FROM raw_data.courier_shifts_incentives
    UNION ALL
    SELECT 'restaurant_commission_contracts' AS child_table, 'restaurant_id' AS key_type, restaurant_id AS key_value
    FROM raw_data.restaurant_commission_contracts
    UNION ALL
    SELECT 'support_refunds_disputes' AS child_table, 'order_id' AS key_type, order_id AS key_value
    FROM raw_data.support_refunds_disputes
    UNION ALL
    SELECT 'app_events' AS child_table, key_type, key_value
    FROM (SELECT user_id, order_id, restaurant_id, promo_code FROM raw_data.app_events)
    UNPIVOT INCLUDE NULLS (key_value FOR key_type IN (user_id, order_id, restaurant_id, promo_code))
    UNION ALL
    SELECT 'driver_gps_pings' AS child_table, key_type, key_value
    FROM (SELECT courier_id, order_id FROM raw_data.driver_gps_pings)
    UNPIVOT INCLUDE NULLS (key_value FOR key_type IN (courier_id, order_id))
)

SELECT
    c.child_table,
    c.key_type,
    CASE c.key_type
        WHEN 'user_id' THEN 'users'
        WHEN 'courier_id' THEN 'couriers'
        WHEN 'restaurant_id' THEN 'restaurants'
        WHEN 'promo_code' THEN 'marketing_campaigns_promos'
        WHEN 'order_id' THEN 'orders'
    END AS parent_table,
    COUNT(*) AS child_rows,
    COUNT(CASE WHEN NULLIF(TRIM(c.key_value), '') IS NULL THEN 1 END) AS missing_keys,
    COUNT(CASE WHEN NULLIF(TRIM(c.key_value), '') IS NOT NULL
                    AND p.key_value IS NULL THEN 1 END) AS unmatched_keys,
    COUNT(CASE WHEN NULLIF(TRIM(c.key_value), '') IS NOT NULL
                    AND p.key_value IS NOT NULL THEN 1 END) AS matched_keys
FROM child_keys AS c
LEFT JOIN parent_keys AS p
    ON c.key_type = p.key_type AND c.key_value = p.key_value
GROUP BY c.child_table, c.key_type
ORDER BY c.child_table, c.key_type;
