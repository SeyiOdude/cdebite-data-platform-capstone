-- Candidate business-rule exceptions and categorical distributions.
-- Same checks as the original profile; use direct aggregates and flat UNION ALL
-- rather than UNPIVOT to avoid the Redshift internal PartiQL AST error.
-- Confirm financial formulas, statuses and time semantics before hard tests.
-- Missing values are covered by the separate completeness profile.

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'negative_subtotal' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN subtotal_amount < 0 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'negative_delivery_fee' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN delivery_fee < 0 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'negative_discount' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN discount_amount < 0 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'negative_total' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN total_amount < 0 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'total_formula_difference' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(total_amount - (subtotal_amount + delivery_fee - discount_amount)) > 0.01 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'preparing_before_placed' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN preparing_at < placed_at THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'pickup_before_preparing' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN picked_up_at < preparing_at THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'delivery_before_pickup' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN delivered_at < picked_up_at THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'delivery_before_placed' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN delivered_at < placed_at THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'cancel_before_placed' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN cancelled_at < placed_at THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'updated_before_placed' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN updated_at < placed_at THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'invalid_delivery_latitude' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(delivery_latitude) > 90 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'orders' AS dataset,
       'invalid_delivery_longitude' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(delivery_longitude) > 180 THEN 1 END) AS affected_rows
FROM raw_data.orders

UNION ALL

SELECT 'rule' AS profile_type, 'order_items' AS dataset,
       'nonpositive_quantity' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN quantity <= 0 THEN 1 END) AS affected_rows
FROM raw_data.order_items

UNION ALL

SELECT 'rule' AS profile_type, 'order_items' AS dataset,
       'negative_unit_price' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN unit_price < 0 THEN 1 END) AS affected_rows
FROM raw_data.order_items

UNION ALL

SELECT 'rule' AS profile_type, 'order_items' AS dataset,
       'negative_line_total' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN line_total < 0 THEN 1 END) AS affected_rows
FROM raw_data.order_items

UNION ALL

SELECT 'rule' AS profile_type, 'order_items' AS dataset,
       'line_total_formula_difference' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(line_total - quantity * unit_price) > 0.01 THEN 1 END) AS affected_rows
FROM raw_data.order_items

UNION ALL

SELECT 'rule' AS profile_type, 'payments' AS dataset,
       'negative_payment_amount' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN amount < 0 THEN 1 END) AS affected_rows
FROM raw_data.payments

UNION ALL

SELECT 'rule' AS profile_type, 'payments' AS dataset,
       'nonpositive_attempt_number' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN attempt_number < 1 THEN 1 END) AS affected_rows
FROM raw_data.payments

UNION ALL

SELECT 'rule' AS profile_type, 'payments' AS dataset,
       'updated_before_created' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN updated_at < created_at THEN 1 END) AS affected_rows
FROM raw_data.payments

UNION ALL

SELECT 'rule' AS profile_type, 'users' AS dataset,
       'updated_before_signup' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN updated_at < signup_at THEN 1 END) AS affected_rows
FROM raw_data.users

UNION ALL

SELECT 'rule' AS profile_type, 'restaurants' AS dataset,
       'invalid_latitude' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(latitude) > 90 THEN 1 END) AS affected_rows
FROM raw_data.restaurants

UNION ALL

SELECT 'rule' AS profile_type, 'restaurants' AS dataset,
       'invalid_longitude' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(longitude) > 180 THEN 1 END) AS affected_rows
FROM raw_data.restaurants

UNION ALL

SELECT 'rule' AS profile_type, 'restaurants' AS dataset,
       'negative_prep_time' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN avg_prep_time_mins < 0 THEN 1 END) AS affected_rows
FROM raw_data.restaurants

UNION ALL

SELECT 'rule' AS profile_type, 'restaurants' AS dataset,
       'updated_before_created' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN updated_at < created_at THEN 1 END) AS affected_rows
FROM raw_data.restaurants

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'invalid_latitude' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(latitude) > 90 THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'invalid_longitude' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ABS(longitude) > 180 THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'negative_speed' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN speed_kmh < 0 THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'invalid_heading' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN heading_deg < 0 OR heading_deg >= 360 THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'negative_accuracy' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN accuracy_m < 0 THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'invalid_battery' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN battery_pct < 0 OR battery_pct > 100 THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'driver_gps_pings' AS dataset,
       'received_before_ping' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN received_at < ping_timestamp THEN 1 END) AS affected_rows
FROM raw_data.driver_gps_pings

UNION ALL

SELECT 'rule' AS profile_type, 'app_events' AS dataset,
       'ingested_before_event' AS check_name, 'flagged_rows' AS category_value,
       COUNT(CASE WHEN ingested_at < event_timestamp THEN 1 END) AS affected_rows
FROM raw_data.app_events

UNION ALL

SELECT 'category' AS profile_type, 'orders' AS dataset,
       'order_status' AS check_name, COALESCE(NULLIF(TRIM(order_status), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.orders
GROUP BY COALESCE(NULLIF(TRIM(order_status), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'payments' AS dataset,
       'payment_status' AS check_name, COALESCE(NULLIF(TRIM(payment_status), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.payments
GROUP BY COALESCE(NULLIF(TRIM(payment_status), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'payments' AS dataset,
       'payment_method' AS check_name, COALESCE(NULLIF(TRIM(payment_method), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.payments
GROUP BY COALESCE(NULLIF(TRIM(payment_method), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'payments' AS dataset,
       'currency' AS check_name, COALESCE(NULLIF(TRIM(currency), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.payments
GROUP BY COALESCE(NULLIF(TRIM(currency), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'users' AS dataset,
       'account_status' AS check_name, COALESCE(NULLIF(TRIM(account_status), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.users
GROUP BY COALESCE(NULLIF(TRIM(account_status), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'couriers' AS dataset,
       'vehicle_type' AS check_name, COALESCE(NULLIF(TRIM(vehicle_type), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.couriers
GROUP BY COALESCE(NULLIF(TRIM(vehicle_type), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'courier_shifts_incentives' AS dataset,
       'vehicle_type' AS check_name, COALESCE(NULLIF(TRIM(vehicle_type), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.courier_shifts_incentives
GROUP BY COALESCE(NULLIF(TRIM(vehicle_type), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'marketing_campaigns_promos' AS dataset,
       'discount_type' AS check_name, COALESCE(NULLIF(TRIM(discount_type), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.marketing_campaigns_promos
GROUP BY COALESCE(NULLIF(TRIM(discount_type), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'support_refunds_disputes' AS dataset,
       'status' AS check_name, COALESCE(NULLIF(TRIM(status), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.support_refunds_disputes
GROUP BY COALESCE(NULLIF(TRIM(status), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'driver_gps_pings' AS dataset,
       'courier_status' AS check_name, COALESCE(NULLIF(TRIM(courier_status), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.driver_gps_pings
GROUP BY COALESCE(NULLIF(TRIM(courier_status), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'app_events' AS dataset,
       'event_name' AS check_name, COALESCE(NULLIF(TRIM(event_name), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.app_events
GROUP BY COALESCE(NULLIF(TRIM(event_name), ''), '(missing)')

UNION ALL

SELECT 'category' AS profile_type, 'app_events' AS dataset,
       'device_platform' AS check_name, COALESCE(NULLIF(TRIM(device_platform), ''), '(missing)') AS category_value,
       COUNT(*) AS affected_rows
FROM raw_data.app_events
GROUP BY COALESCE(NULLIF(TRIM(device_platform), ''), '(missing)')
ORDER BY profile_type DESC, dataset, check_name, category_value;
