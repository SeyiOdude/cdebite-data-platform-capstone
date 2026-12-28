-- Grain: order_id + stage_name; hash length-prefixed fields for BI single-column key.
-- Stage durations overlap with the total stage; never sum all stages as total delivery time.
SELECT MD5(CAST(LENGTH(a.order_id) AS VARCHAR(16)) || ':' || a.order_id || ':' || a.stage_name) AS delivery_stage_key,
    a.order_id,a.stage_name,o.user_id,o.restaurant_id,o.courier_id,o.order_date,o.restaurant_city_key,
    o.cuisine_key,a.order_status,a.duration_seconds,a.chronology_valid,a.benchmark_week,
    a.benchmark_scope,a.sample_count,a.p50_seconds,a.p90_seconds,a.deviation_from_p50_seconds,a.benchmark_status
FROM {{ ref('int_delivery_anomalies') }} a
LEFT JOIN {{ ref('fact_orders') }} o ON a.order_id=o.order_id
