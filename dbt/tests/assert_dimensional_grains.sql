-- One published fact row for every row at the corresponding validated source grain.
SELECT 'order_count' AS failed_check
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_orders') }})<>(SELECT COUNT(*) FROM {{ ref('stg_orders') }})
UNION ALL SELECT 'item_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_order_items') }})<>(SELECT COUNT(*) FROM {{ ref('stg_order_items') }})
UNION ALL SELECT 'payment_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_payment_attempts') }})<>(SELECT COUNT(*) FROM {{ ref('stg_payments') }})
UNION ALL SELECT 'ticket_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_support_tickets') }})<>(SELECT COUNT(*) FROM {{ ref('stg_support_refunds_disputes') }})
UNION ALL SELECT 'shift_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_courier_shifts') }})<>(SELECT COUNT(*) FROM {{ ref('int_courier_capacity_costs') }})
UNION ALL SELECT 'delivery_stage_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_delivery_stages') }})<>(SELECT COUNT(*) FROM {{ ref('int_delivery_anomalies') }})
UNION ALL SELECT 'session_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_customer_sessions') }})<>(SELECT COUNT(*) FROM {{ ref('int_session_funnel') }})
UNION ALL SELECT 'campaign_participation_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_campaign_participation') }})<>(SELECT COUNT(*) FROM {{ ref('int_customer_campaign_participation') }})
UNION ALL SELECT 'city_hour_count'
FROM (SELECT 1 AS anchor_value) anchor_row
WHERE (SELECT COUNT(*) FROM {{ ref('fact_courier_city_hour') }})<>(SELECT COUNT(*) FROM {{ ref('int_courier_coverage_hourly') }})
UNION ALL SELECT 'stage_key' FROM {{ ref('fact_delivery_stages') }} GROUP BY order_id,stage_name HAVING COUNT(*)<>1
UNION ALL SELECT 'session_key' FROM {{ ref('fact_customer_sessions') }} GROUP BY user_id,session_id HAVING COUNT(*)<>1
UNION ALL SELECT 'campaign_key' FROM {{ ref('fact_campaign_participation') }} GROUP BY user_id,campaign_promo_id HAVING COUNT(*)<>1
UNION ALL SELECT 'city_hour_key' FROM {{ ref('fact_courier_city_hour') }} GROUP BY city_key,demand_hour HAVING COUNT(*)<>1
