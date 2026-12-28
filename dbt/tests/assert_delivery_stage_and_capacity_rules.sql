SELECT 'duplicate_stage_observation' AS failed_check
FROM {{ ref('int_delivery_stage_observations') }}
GROUP BY order_id, stage_name HAVING COUNT(*) <> 1
UNION ALL
SELECT 'duplicate_anomaly' FROM {{ ref('int_delivery_anomalies') }}
GROUP BY order_id, stage_name HAVING COUNT(*) <> 1
UNION ALL
SELECT 'invalid_hourly_grain' FROM {{ ref('int_courier_coverage_hourly') }}
GROUP BY city_key, demand_hour HAVING COUNT(*) <> 1
UNION ALL
SELECT 'invalid_capacity' FROM {{ ref('int_courier_coverage_hourly') }}
WHERE scheduled_courier_seconds < 0
   OR (scheduled_courier_seconds = 0 AND orders_per_scheduled_courier_hour IS NOT NULL)
   OR (overlap_flagged_shift_count > 0 AND orders_per_scheduled_courier_hour IS NOT NULL)
   OR cancelled_order_count > placed_order_count
UNION ALL
SELECT 'negative_or_invalid_duration' FROM {{ ref('int_delivery_stage_observations') }}
WHERE duration_seconds < 0 OR (NOT chronology_valid AND duration_seconds IS NOT NULL)
UNION ALL
SELECT 'segment_conservation' FROM {{ ref('int_order_shift_coverage') }}
WHERE candidate_segment_count <> allocated_segment_count + no_shift_segment_count
    + ambiguous_segment_count + partial_or_invalid_segment_count
