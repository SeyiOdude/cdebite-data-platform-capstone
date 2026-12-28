-- Completeness profile for every source/business field (Airbyte metadata excluded).
-- Text NULLs, empty values and space-only strings count as missing.
-- UNPIVOT converts per-table aggregates into a compact, one-row-per-field report.
-- Only missing fields are shown. Missing does not automatically mean invalid.
WITH metrics AS (
    SELECT 'orders' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(user_id), '')) AS user_id,
               COUNT(*) - COUNT(NULLIF(TRIM(order_id), '')) AS order_id,
               COUNT(*) - COUNT(placed_at) AS placed_at,
               COUNT(*) - COUNT(NULLIF(TRIM(courier_id), '')) AS courier_id,
               COUNT(*) - COUNT(NULLIF(TRIM(promo_code), '')) AS promo_code,
               COUNT(*) - COUNT(updated_at) AS updated_at,
               COUNT(*) - COUNT(cancelled_at) AS cancelled_at,
               COUNT(*) - COUNT(delivered_at) AS delivered_at,
               COUNT(*) - COUNT(delivery_fee) AS delivery_fee,
               COUNT(*) - COUNT(NULLIF(TRIM(order_status), '')) AS order_status,
               COUNT(*) - COUNT(picked_up_at) AS picked_up_at,
               COUNT(*) - COUNT(preparing_at) AS preparing_at,
               COUNT(*) - COUNT(total_amount) AS total_amount,
               COUNT(*) - COUNT(NULLIF(TRIM(restaurant_id), '')) AS restaurant_id,
               COUNT(*) - COUNT(discount_amount) AS discount_amount,
               COUNT(*) - COUNT(subtotal_amount) AS subtotal_amount,
               COUNT(*) - COUNT(delivery_latitude) AS delivery_latitude,
               COUNT(*) - COUNT(delivery_longitude) AS delivery_longitude
        FROM raw_data.orders
    )
    UNPIVOT (missing_rows FOR field_name IN (user_id, order_id, placed_at, courier_id, promo_code, updated_at, cancelled_at, delivered_at, delivery_fee, order_status, picked_up_at, preparing_at, total_amount, restaurant_id, discount_amount, subtotal_amount, delivery_latitude, delivery_longitude))

    UNION ALL

    SELECT 'order_items' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(order_id), '')) AS order_id,
               COUNT(*) - COUNT(quantity) AS quantity,
               COUNT(*) - COUNT(NULLIF(TRIM(item_name), '')) AS item_name,
               COUNT(*) - COUNT(created_at) AS created_at,
               COUNT(*) - COUNT(line_total) AS line_total,
               COUNT(*) - COUNT(unit_price) AS unit_price,
               COUNT(*) - COUNT(NULLIF(TRIM(item_category), '')) AS item_category,
               COUNT(*) - COUNT(NULLIF(TRIM(order_item_id), '')) AS order_item_id
        FROM raw_data.order_items
    )
    UNPIVOT (missing_rows FOR field_name IN (order_id, quantity, item_name, created_at, line_total, unit_price, item_category, order_item_id))

    UNION ALL

    SELECT 'payments' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(amount) AS amount,
               COUNT(*) - COUNT(NULLIF(TRIM(currency), '')) AS currency,
               COUNT(*) - COUNT(NULLIF(TRIM(order_id), '')) AS order_id,
               COUNT(*) - COUNT(created_at) AS created_at,
               COUNT(*) - COUNT(NULLIF(TRIM(payment_id), '')) AS payment_id,
               COUNT(*) - COUNT(updated_at) AS updated_at,
               COUNT(*) - COUNT(attempt_number) AS attempt_number,
               COUNT(*) - COUNT(NULLIF(TRIM(payment_method), '')) AS payment_method,
               COUNT(*) - COUNT(NULLIF(TRIM(payment_status), '')) AS payment_status,
               COUNT(*) - COUNT(NULLIF(TRIM(provider_txn_ref), '')) AS provider_txn_ref
        FROM raw_data.payments
    )
    UNPIVOT (missing_rows FOR field_name IN (amount, currency, order_id, created_at, payment_id, updated_at, attempt_number, payment_method, payment_status, provider_txn_ref))

    UNION ALL

    SELECT 'users' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(city), '')) AS city,
               COUNT(*) - COUNT(NULLIF(TRIM(email), '')) AS email,
               COUNT(*) - COUNT(NULLIF(TRIM(user_id), '')) AS user_id,
               COUNT(*) - COUNT(NULLIF(TRIM(full_name), '')) AS full_name,
               COUNT(*) - COUNT(signup_at) AS signup_at,
               COUNT(*) - COUNT(updated_at) AS updated_at,
               COUNT(*) - COUNT(NULLIF(TRIM(phone_number), '')) AS phone_number,
               COUNT(*) - COUNT(NULLIF(TRIM(account_status), '')) AS account_status
        FROM raw_data.users
    )
    UNPIVOT (missing_rows FOR field_name IN (city, email, user_id, full_name, signup_at, updated_at, phone_number, account_status))

    UNION ALL

    SELECT 'restaurants' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(city), '')) AS city,
               COUNT(*) - COUNT(latitude) AS latitude,
               COUNT(*) - COUNT(is_active) AS is_active,
               COUNT(*) - COUNT(longitude) AS longitude,
               COUNT(*) - COUNT(created_at) AS created_at,
               COUNT(*) - COUNT(updated_at) AS updated_at,
               COUNT(*) - COUNT(NULLIF(TRIM(cuisine_type), '')) AS cuisine_type,
               COUNT(*) - COUNT(NULLIF(TRIM(restaurant_id), '')) AS restaurant_id,
               COUNT(*) - COUNT(NULLIF(TRIM(street_address), '')) AS street_address,
               COUNT(*) - COUNT(NULLIF(TRIM(restaurant_name), '')) AS restaurant_name,
               COUNT(*) - COUNT(avg_prep_time_mins) AS avg_prep_time_mins
        FROM raw_data.restaurants
    )
    UNPIVOT (missing_rows FOR field_name IN (city, latitude, is_active, longitude, created_at, updated_at, cuisine_type, restaurant_id, street_address, restaurant_name, avg_prep_time_mins))

    UNION ALL

    SELECT 'couriers' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(city), '')) AS city,
               COUNT(*) - COUNT(NULLIF(TRIM(full_name), '')) AS full_name,
               COUNT(*) - COUNT(NULLIF(TRIM(courier_id), '')) AS courier_id,
               COUNT(*) - COUNT(created_at) AS created_at,
               COUNT(*) - COUNT(NULLIF(TRIM(phone_number), '')) AS phone_number,
               COUNT(*) - COUNT(NULLIF(TRIM(vehicle_type), '')) AS vehicle_type
        FROM raw_data.couriers
    )
    UNPIVOT (missing_rows FOR field_name IN (city, full_name, courier_id, created_at, phone_number, vehicle_type))

    UNION ALL

    SELECT 'courier_shifts_incentives' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(city), '')) AS city,
               COUNT(*) - COUNT(NULLIF(TRIM(shift_id), '')) AS shift_id,
               COUNT(*) - COUNT(NULLIF(TRIM(courier_id), '')) AS courier_id,
               COUNT(*) - COUNT(NULLIF(TRIM(shift_end_ts), '')) AS shift_end_ts,
               COUNT(*) - COUNT(NULLIF(TRIM(vehicle_type), '')) AS vehicle_type,
               COUNT(*) - COUNT(NULLIF(TRIM(shift_start_ts), '')) AS shift_start_ts,
               COUNT(*) - COUNT(NULLIF(TRIM(base_hourly_rate), '')) AS base_hourly_rate,
               COUNT(*) - COUNT(NULLIF(TRIM(peak_bonus_per_order), '')) AS peak_bonus_per_order
        FROM raw_data.courier_shifts_incentives
    )
    UNPIVOT (missing_rows FOR field_name IN (city, shift_id, courier_id, shift_end_ts, vehicle_type, shift_start_ts, base_hourly_rate, peak_bonus_per_order))

    UNION ALL

    SELECT 'marketing_campaigns_promos' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(end_date), '')) AS end_date,
               COUNT(*) - COUNT(NULLIF(TRIM(promo_code), '')) AS promo_code,
               COUNT(*) - COUNT(NULLIF(TRIM(start_date), '')) AS start_date,
               COUNT(*) - COUNT(NULLIF(TRIM(target_city), '')) AS target_city,
               COUNT(*) - COUNT(NULLIF(TRIM(campaign_name), '')) AS campaign_name,
               COUNT(*) - COUNT(NULLIF(TRIM(discount_type), '')) AS discount_type,
               COUNT(*) - COUNT(NULLIF(TRIM(discount_value), '')) AS discount_value,
               COUNT(*) - COUNT(NULLIF(TRIM(campaign_promo_id), '')) AS campaign_promo_id,
               COUNT(*) - COUNT(NULLIF(TRIM(min_order_subtotal), '')) AS min_order_subtotal
        FROM raw_data.marketing_campaigns_promos
    )
    UNPIVOT (missing_rows FOR field_name IN (end_date, promo_code, start_date, target_city, campaign_name, discount_type, discount_value, campaign_promo_id, min_order_subtotal))

    UNION ALL

    SELECT 'restaurant_commission_contracts' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(contract_id), '')) AS contract_id,
               COUNT(*) - COUNT(NULLIF(TRIM(effective_to), '')) AS effective_to,
               COUNT(*) - COUNT(NULLIF(TRIM(restaurant_id), '')) AS restaurant_id,
               COUNT(*) - COUNT(NULLIF(TRIM(commission_pct), '')) AS commission_pct,
               COUNT(*) - COUNT(NULLIF(TRIM(effective_from), '')) AS effective_from,
               COUNT(*) - COUNT(NULLIF(TRIM(onboarding_fee), '')) AS onboarding_fee,
               COUNT(*) - COUNT(NULLIF(TRIM(restaurant_name), '')) AS restaurant_name
        FROM raw_data.restaurant_commission_contracts
    )
    UNPIVOT (missing_rows FOR field_name IN (contract_id, effective_to, restaurant_id, commission_pct, effective_from, onboarding_fee, restaurant_name))

    UNION ALL

    SELECT 'support_refunds_disputes' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(reason), '')) AS reason,
               COUNT(*) - COUNT(NULLIF(TRIM(status), '')) AS status,
               COUNT(*) - COUNT(NULLIF(TRIM(order_id), '')) AS order_id,
               COUNT(*) - COUNT(NULLIF(TRIM(ticket_id), '')) AS ticket_id,
               COUNT(*) - COUNT(NULLIF(TRIM(created_at), '')) AS created_at,
               COUNT(*) - COUNT(NULLIF(TRIM(refund_amount), '')) AS refund_amount
        FROM raw_data.support_refunds_disputes
    )
    UNPIVOT (missing_rows FOR field_name IN (reason, status, order_id, ticket_id, created_at, refund_amount))

    UNION ALL

    SELECT 'app_events' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(event_id), '')) AS event_id,
               COUNT(*) - COUNT(NULLIF(TRIM(session_id), '')) AS session_id,
               COUNT(*) - COUNT(NULLIF(TRIM(user_id), '')) AS user_id,
               COUNT(*) - COUNT(NULLIF(TRIM(order_id), '')) AS order_id,
               COUNT(*) - COUNT(NULLIF(TRIM(restaurant_id), '')) AS restaurant_id,
               COUNT(*) - COUNT(NULLIF(TRIM(event_name), '')) AS event_name,
               COUNT(*) - COUNT(event_timestamp) AS event_timestamp,
               COUNT(*) - COUNT(ingested_at) AS ingested_at,
               COUNT(*) - COUNT(NULLIF(TRIM(promo_code), '')) AS promo_code,
               COUNT(*) - COUNT(NULLIF(TRIM(device_platform), '')) AS device_platform,
               COUNT(*) - COUNT(NULLIF(TRIM(app_version), '')) AS app_version,
               COUNT(*) - COUNT(NULLIF(TRIM(city), '')) AS city,
               COUNT(*) - COUNT(NULLIF(TRIM(event_properties), '')) AS event_properties
        FROM raw_data.app_events
    )
    UNPIVOT (missing_rows FOR field_name IN (event_id, session_id, user_id, order_id, restaurant_id, event_name, event_timestamp, ingested_at, promo_code, device_platform, app_version, city, event_properties))

    UNION ALL

    SELECT 'driver_gps_pings' AS dataset, field_name, total_rows, missing_rows
    FROM (
        SELECT COUNT(*) AS total_rows,
               COUNT(*) - COUNT(NULLIF(TRIM(ping_id), '')) AS ping_id,
               COUNT(*) - COUNT(NULLIF(TRIM(courier_id), '')) AS courier_id,
               COUNT(*) - COUNT(NULLIF(TRIM(order_id), '')) AS order_id,
               COUNT(*) - COUNT(ping_timestamp) AS ping_timestamp,
               COUNT(*) - COUNT(received_at) AS received_at,
               COUNT(*) - COUNT(latitude) AS latitude,
               COUNT(*) - COUNT(longitude) AS longitude,
               COUNT(*) - COUNT(speed_kmh) AS speed_kmh,
               COUNT(*) - COUNT(heading_deg) AS heading_deg,
               COUNT(*) - COUNT(accuracy_m) AS accuracy_m,
               COUNT(*) - COUNT(NULLIF(TRIM(courier_status), '')) AS courier_status,
               COUNT(*) - COUNT(battery_pct) AS battery_pct
        FROM raw_data.driver_gps_pings
    )
    UNPIVOT (missing_rows FOR field_name IN (ping_id, courier_id, order_id, ping_timestamp, received_at, latitude, longitude, speed_kmh, heading_deg, accuracy_m, courier_status, battery_pct))
)
SELECT dataset, field_name, total_rows, missing_rows,
       ROUND(100.0 * missing_rows / NULLIF(total_rows, 0), 2) AS missing_pct
FROM metrics
WHERE missing_rows > 0
ORDER BY dataset, field_name;
