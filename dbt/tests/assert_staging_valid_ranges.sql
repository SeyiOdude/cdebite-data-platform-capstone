-- Fail for impossible ranges or reversed time boundaries in staged records.
-- Optional timestamps are intentionally not required by these comparisons.
-- Financial formula checks remain diagnostic until business definitions are confirmed.
SELECT 'orders' AS dataset, order_id AS business_id
FROM {{ ref('stg_orders') }}
WHERE (subtotal_amount < 0 OR delivery_fee < 0 OR discount_amount < 0 OR total_amount < 0)
   OR (preparing_at < placed_at OR picked_up_at < preparing_at OR delivered_at < picked_up_at OR delivered_at < placed_at OR cancelled_at < placed_at OR updated_at < placed_at)
   OR (ABS(delivery_latitude) > 90 OR ABS(delivery_longitude) > 180)

UNION ALL

SELECT 'order_items' AS dataset, order_item_id AS business_id
FROM {{ ref('stg_order_items') }}
WHERE (quantity <= 0 OR unit_price < 0 OR line_total < 0)

UNION ALL

SELECT 'payments' AS dataset, payment_id AS business_id
FROM {{ ref('stg_payments') }}
WHERE (amount < 0 OR attempt_number < 1 OR updated_at < created_at)

UNION ALL

SELECT 'users' AS dataset, user_id AS business_id
FROM {{ ref('stg_users') }}
WHERE (updated_at < signup_at)

UNION ALL

SELECT 'restaurants' AS dataset, restaurant_id AS business_id
FROM {{ ref('stg_restaurants') }}
WHERE (ABS(latitude) > 90 OR ABS(longitude) > 180 OR avg_prep_time_mins < 0 OR updated_at < created_at)

UNION ALL

SELECT 'driver_gps_pings' AS dataset, ping_id AS business_id
FROM {{ ref('stg_driver_gps_pings') }}
WHERE (ABS(latitude) > 90 OR ABS(longitude) > 180 OR speed_kmh < 0 OR accuracy_m < 0 OR battery_pct < 0 OR battery_pct > 100)
   OR (heading_deg < 0 OR heading_deg >= 360)
   OR (first_received_at < ping_timestamp OR last_received_at < first_received_at OR receipt_count < 1)

UNION ALL

SELECT 'app_events' AS dataset, event_id AS business_id
FROM {{ ref('stg_app_events') }}
WHERE (ingested_at < event_timestamp)

UNION ALL

SELECT 'courier_shifts_incentives' AS dataset, shift_id AS business_id
FROM {{ ref('stg_courier_shifts_incentives') }}
WHERE (shift_end_ts <= shift_start_ts OR base_hourly_rate < 0 OR peak_bonus_per_order < 0)

UNION ALL

SELECT 'marketing_campaigns_promos' AS dataset, campaign_promo_id AS business_id
FROM {{ ref('stg_marketing_campaigns_promos') }}
WHERE (end_date < start_date OR discount_value < 0 OR min_order_subtotal < 0)
   OR (discount_type = 'percentage' AND discount_value > 100)

UNION ALL

SELECT 'restaurant_commission_contracts' AS dataset, contract_id AS business_id
FROM {{ ref('stg_restaurant_commission_contracts') }}
WHERE (effective_to < effective_from OR commission_pct < 0 OR commission_pct > 100 OR onboarding_fee < 0)

UNION ALL

SELECT 'support_refunds_disputes' AS dataset, ticket_id AS business_id
FROM {{ ref('stg_support_refunds_disputes') }}
WHERE (refund_amount < 0)
