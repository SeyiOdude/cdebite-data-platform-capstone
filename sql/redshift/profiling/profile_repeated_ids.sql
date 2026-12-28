-- Profile the five raw tables with repeated business identifiers.
-- Compare all source columns, excluding Airbyte ingestion metadata.
-- GROUP BY uses SQL value equality (including grouped NULL values).
-- Timestamp ordering is diagnostic only: no winner is selected or deleted.

WITH payloads AS (
    SELECT
        'order_items' AS dataset,
        order_item_id AS business_id,
        created_at AS candidate_ts,
        COUNT(*) AS copies
    FROM raw_data.order_items
    WHERE order_item_id IS NOT NULL
    GROUP BY order_item_id, order_id, quantity, item_name, created_at,
             line_total, unit_price, item_category

    UNION ALL

    SELECT 'payments', payment_id, updated_at, COUNT(*)
    FROM raw_data.payments
    WHERE payment_id IS NOT NULL
    GROUP BY payment_id, amount, currency, order_id, created_at, updated_at,
             attempt_number, payment_method, payment_status, provider_txn_ref

    UNION ALL

    SELECT 'restaurants', restaurant_id, updated_at, COUNT(*)
    FROM raw_data.restaurants
    WHERE restaurant_id IS NOT NULL
    GROUP BY restaurant_id, city, latitude, is_active, longitude,
             created_at, updated_at, cuisine_type, street_address,
             restaurant_name, avg_prep_time_mins

    UNION ALL

    SELECT 'users', user_id, updated_at, COUNT(*)
    FROM raw_data.users
    WHERE user_id IS NOT NULL
    GROUP BY user_id, city, email, full_name, signup_at,
             updated_at, phone_number, account_status

    UNION ALL

    SELECT 'driver_gps_pings', ping_id, received_at, COUNT(*)
    FROM raw_data.driver_gps_pings
    WHERE ping_id IS NOT NULL
    GROUP BY ping_id, courier_id, order_id, ping_timestamp, received_at,
             latitude, longitude, speed_kmh, heading_deg, accuracy_m,
             courier_status, battery_pct
),

version_times AS (
    SELECT
        *,
        MAX(candidate_ts) OVER (
            PARTITION BY dataset, business_id
        ) AS latest_ts
    FROM payloads
),

key_stats AS (
    SELECT
        dataset,
        business_id,
        SUM(copies) AS raw_rows,
        COUNT(*) AS payload_versions,
        SUM(CASE WHEN candidate_ts IS NULL THEN 1 ELSE 0 END) AS missing_times,
        SUM(CASE WHEN candidate_ts = latest_ts THEN 1 ELSE 0 END) AS latest_versions
    FROM version_times
    GROUP BY dataset, business_id
)

SELECT
    dataset,
    SUM(raw_rows) AS nonnull_id_rows,
    COUNT(*) AS distinct_ids,
    SUM(CASE WHEN raw_rows > 1 THEN 1 ELSE 0 END) AS repeated_ids,
    SUM(raw_rows - 1) AS extra_rows,
    SUM(raw_rows - payload_versions) AS identical_extra_rows,
    SUM(payload_versions - 1) AS different_extra_rows,
    SUM(CASE WHEN payload_versions > 1 AND missing_times > 0
             THEN 1 ELSE 0 END) AS changed_ids_missing_time,
    SUM(CASE WHEN payload_versions > 1 AND latest_versions > 1
             THEN 1 ELSE 0 END) AS changed_ids_latest_tie
FROM key_stats
GROUP BY dataset
ORDER BY dataset;
