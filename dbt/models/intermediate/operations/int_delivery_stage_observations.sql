-- Grain: order_id + stage_name (four rows for every order, retaining NULL durations).
-- Combined preparation-to-pickup cannot be decomposed without a meal-ready timestamp.
WITH stage_names AS (
    SELECT 'placed_to_preparing' AS stage_name
    UNION ALL SELECT 'preparing_to_pickup'
    UNION ALL SELECT 'pickup_to_delivery'
    UNION ALL SELECT 'placed_to_delivery'
)
SELECT t.order_id, t.order_status, t.placed_at, t.delivered_at, t.benchmark_week,
    t.city_key, t.cuisine_key, t.hour_band, t.distance_band,
    t.chronology_valid, n.stage_name,
    CASE n.stage_name
        WHEN 'placed_to_preparing' THEN t.placed_to_preparing_seconds
        WHEN 'preparing_to_pickup' THEN t.preparing_to_pickup_seconds
        WHEN 'pickup_to_delivery' THEN t.pickup_to_delivery_seconds
        WHEN 'placed_to_delivery' THEN t.placed_to_delivery_seconds
    END AS duration_seconds
FROM {{ ref('int_delivery_timings') }} t
CROSS JOIN stage_names n
