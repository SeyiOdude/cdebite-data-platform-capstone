-- Grain: restaurant city + observed order-bearing hour. Not a complete hourly spine.
SELECT MD5(CAST(LENGTH(city_key) AS VARCHAR(16)) || ':' || city_key || ':' || CAST(demand_hour AS VARCHAR(32))) AS city_hour_key,
    city_key,demand_hour,CAST(demand_hour AS DATE) AS demand_date,
    placed_order_count,cancelled_order_count,scheduled_courier_count,matched_shift_count,
    overlap_flagged_shift_count,scheduled_courier_seconds,scheduled_courier_hours,
    orders_per_scheduled_courier_hour,hourly_coverage_status
FROM {{ ref('int_courier_coverage_hourly') }}
