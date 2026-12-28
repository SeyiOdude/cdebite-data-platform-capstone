-- Every nonblank source ID must be represented exactly once in staging.
-- The generic unique/not_null tests independently enforce the model grain.
WITH counts AS (
    SELECT 'orders' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(order_id), '')) FROM {{ source('supabase', 'orders') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_orders') }}) AS staged_rows
    UNION ALL
    SELECT 'order_items' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(order_item_id), '')) FROM {{ source('supabase', 'order_items') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_order_items') }}) AS staged_rows
    UNION ALL
    SELECT 'payments' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(payment_id), '')) FROM {{ source('supabase', 'payments') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_payments') }}) AS staged_rows
    UNION ALL
    SELECT 'users' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(user_id), '')) FROM {{ source('supabase', 'users') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_users') }}) AS staged_rows
    UNION ALL
    SELECT 'restaurants' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(restaurant_id), '')) FROM {{ source('supabase', 'restaurants') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_restaurants') }}) AS staged_rows
    UNION ALL
    SELECT 'couriers' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(courier_id), '')) FROM {{ source('supabase', 'couriers') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_couriers') }}) AS staged_rows
    UNION ALL
    SELECT 'courier_shifts_incentives' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(shift_id), '')) FROM {{ source('google_sheets', 'courier_shifts_incentives') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_courier_shifts_incentives') }}) AS staged_rows
    UNION ALL
    SELECT 'marketing_campaigns_promos' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(campaign_promo_id), '')) FROM {{ source('google_sheets', 'marketing_campaigns_promos') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_marketing_campaigns_promos') }}) AS staged_rows
    UNION ALL
    SELECT 'restaurant_commission_contracts' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(contract_id), '')) FROM {{ source('google_sheets', 'restaurant_commission_contracts') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_restaurant_commission_contracts') }}) AS staged_rows
    UNION ALL
    SELECT 'support_refunds_disputes' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(ticket_id), '')) FROM {{ source('google_sheets', 'support_refunds_disputes') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_support_refunds_disputes') }}) AS staged_rows
    UNION ALL
    SELECT 'app_events' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(event_id), '')) FROM {{ source('telemetry', 'app_events') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_app_events') }}) AS staged_rows
    UNION ALL
    SELECT 'driver_gps_pings' AS dataset,
           (SELECT COUNT(DISTINCT NULLIF(TRIM(ping_id), '')) FROM {{ source('telemetry', 'driver_gps_pings') }}) AS source_ids,
           (SELECT COUNT(*) FROM {{ ref('stg_driver_gps_pings') }}) AS staged_rows
)

SELECT dataset, source_ids, staged_rows
FROM counts
WHERE source_ids <> staged_rows
