-- Grain: city_key + demand_hour, only order-bearing hours with a recorded restaurant city.
-- Demand is aggregated before joining shifts, preventing order/shift fan-out.
-- Supply is prorated to the part of the hour within a scheduled shift.
-- Scheduled supply is NOT actual attendance or proof of insufficient coverage.
WITH demand AS (
    SELECT city_key, demand_hour,
        COUNT(*) AS placed_order_count,
        COUNT(CASE WHEN order_status = 'cancelled' THEN 1 END) AS cancelled_order_count
    FROM {{ ref('int_delivery_timings') }}
    WHERE city_key IS NOT NULL AND demand_hour IS NOT NULL
    GROUP BY city_key, demand_hour
),
supply AS (
    SELECT d.city_key, d.demand_hour,
        COUNT(DISTINCT s.courier_id) AS scheduled_courier_count,
        COUNT(s.shift_id) AS matched_shift_count,
        COUNT(CASE WHEN s.overlapping_shift_count > 0 THEN 1 END) AS overlap_flagged_shift_count,
        SUM(CASE WHEN s.shift_id IS NOT NULL THEN DATEDIFF(second,
            GREATEST(d.demand_hour, s.shift_start_ts),
            LEAST(DATEADD(hour, 1, d.demand_hour), s.shift_end_ts)) ELSE 0 END) AS scheduled_courier_seconds
    FROM demand d
    LEFT JOIN {{ ref('int_courier_capacity_costs') }} s
        ON d.city_key = LOWER(s.city)
        AND s.scheduled_seconds > 0
        AND s.shift_start_ts < DATEADD(hour, 1, d.demand_hour)
        AND s.shift_end_ts > d.demand_hour
    GROUP BY d.city_key, d.demand_hour
)
SELECT d.*, s.scheduled_courier_count, s.matched_shift_count, s.overlap_flagged_shift_count,
    s.scheduled_courier_seconds,
    CAST(s.scheduled_courier_seconds / 3600.0 AS DECIMAL(18,4)) AS scheduled_courier_hours,
    CASE WHEN s.scheduled_courier_seconds > 0 AND s.overlap_flagged_shift_count = 0
        THEN CAST(d.placed_order_count * 3600.0 / s.scheduled_courier_seconds AS DECIMAL(18,4))
    END AS orders_per_scheduled_courier_hour,
    CASE WHEN s.overlap_flagged_shift_count > 0 THEN 'ambiguous_scheduled_capacity'
        WHEN s.scheduled_courier_seconds = 0 THEN 'no_recorded_scheduled_capacity'
        ELSE 'scheduled_capacity_observed' END AS hourly_coverage_status
FROM demand d
JOIN supply s ON d.city_key = s.city_key AND d.demand_hour = s.demand_hour
