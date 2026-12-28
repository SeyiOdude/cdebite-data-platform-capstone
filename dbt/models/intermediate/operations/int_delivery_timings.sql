-- Grain: one row per staged order.
-- Timestamps are observations, not promised ETA or proof of cause.
-- Restaurant city is a demand-location proxy; distance is great-circle, not road distance.
WITH context AS (
    SELECT o.order_id, o.user_id, o.restaurant_id, o.courier_id, o.order_status,
        o.placed_at, o.preparing_at, o.picked_up_at, o.delivered_at, o.cancelled_at,
        LOWER(r.city) AS city_key, LOWER(r.cuisine_type) AS cuisine_key,
        r.avg_prep_time_mins AS restaurant_reported_prep_minutes,
        DATE_TRUNC('week', o.placed_at) AS benchmark_week,
        DATE_TRUNC('hour', o.placed_at) AS demand_hour,
        CASE
            WHEN EXTRACT(hour FROM o.placed_at) BETWEEN 0 AND 5 THEN '00-05'
            WHEN EXTRACT(hour FROM o.placed_at) BETWEEN 6 AND 11 THEN '06-11'
            WHEN EXTRACT(hour FROM o.placed_at) BETWEEN 12 AND 17 THEN '12-17'
            WHEN EXTRACT(hour FROM o.placed_at) BETWEEN 18 AND 23 THEN '18-23'
        END AS hour_band,
        CASE WHEN r.latitude BETWEEN -90 AND 90 AND r.longitude BETWEEN -180 AND 180
            AND o.delivery_latitude BETWEEN -90 AND 90 AND o.delivery_longitude BETWEEN -180 AND 180
            THEN CAST(6371.0 * ACOS(LEAST(1.0, GREATEST(-1.0,
                SIN(RADIANS(r.latitude)) * SIN(RADIANS(o.delivery_latitude)) +
                COS(RADIANS(r.latitude)) * COS(RADIANS(o.delivery_latitude)) *
                COS(RADIANS(o.delivery_longitude - r.longitude))
            ))) AS DECIMAL(12,4))
        END AS straight_line_distance_km
    FROM {{ ref('stg_orders') }} o
    LEFT JOIN {{ ref('stg_restaurants') }} r ON o.restaurant_id = r.restaurant_id
),
validated AS (
    SELECT *,
        CASE WHEN placed_at IS NULL THEN FALSE
            WHEN order_status = 'cancelled' AND (cancelled_at IS NULL OR cancelled_at < placed_at) THEN FALSE
            WHEN order_status = 'delivered' AND (delivered_at IS NULL OR delivered_at < placed_at) THEN FALSE
            WHEN preparing_at < placed_at OR picked_up_at < placed_at OR picked_up_at < preparing_at
              OR delivered_at < picked_up_at OR delivered_at < preparing_at OR delivered_at < placed_at
              OR (order_status = 'cancelled' AND delivered_at IS NOT NULL)
              OR (order_status = 'delivered' AND cancelled_at IS NOT NULL)
              OR (order_status = 'cancelled' AND (preparing_at > cancelled_at OR picked_up_at > cancelled_at))
            THEN FALSE ELSE TRUE END AS chronology_valid,
        CASE WHEN straight_line_distance_km IS NULL THEN NULL
             WHEN straight_line_distance_km < 2 THEN '0-2km'
             WHEN straight_line_distance_km < 5 THEN '2-5km'
             WHEN straight_line_distance_km < 10 THEN '5-10km'
             ELSE '10km+' END AS distance_band
    FROM context
)
SELECT *,
    CASE WHEN chronology_valid AND preparing_at IS NOT NULL
        THEN DATEDIFF(second, placed_at, preparing_at) END AS placed_to_preparing_seconds,
    CASE WHEN chronology_valid AND preparing_at IS NOT NULL AND picked_up_at IS NOT NULL
        THEN DATEDIFF(second, preparing_at, picked_up_at) END AS preparing_to_pickup_seconds,
    CASE WHEN chronology_valid AND order_status = 'delivered' AND picked_up_at IS NOT NULL
        AND delivered_at IS NOT NULL THEN DATEDIFF(second, picked_up_at, delivered_at) END
        AS pickup_to_delivery_seconds,
    CASE WHEN chronology_valid AND order_status = 'delivered' AND delivered_at IS NOT NULL
        THEN DATEDIFF(second, placed_at, delivered_at) END AS placed_to_delivery_seconds,
    CASE WHEN chronology_valid AND order_status = 'cancelled'
        THEN DATEDIFF(second, placed_at, cancelled_at) END AS placed_to_cancellation_seconds,
    CASE WHEN order_status <> 'cancelled' OR order_status IS NULL THEN 'not_cancelled'
        WHEN NOT chronology_valid THEN 'invalid_chronology'
        WHEN picked_up_at IS NOT NULL THEN 'pickup_observed_before_cancellation'
        WHEN preparing_at IS NOT NULL THEN 'preparation_observed_before_cancellation'
        ELSE 'placement_only_observed_before_cancellation'
    END AS cancellation_last_observed_stage,
    'unavailable_missing_customer_promise' AS promised_sla_status,
    'unavailable_missing_meal_ready_timestamp' AS preparation_collection_split_status
FROM validated
