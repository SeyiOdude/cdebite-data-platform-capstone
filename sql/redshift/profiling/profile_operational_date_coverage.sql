-- Compare event-time and schedule coverage before interpreting unallocated costs.
-- This reports bounds, not a proof of continuous coverage between them.
-- Adjust dbt schema names if your target differs from the verified dev profile.
SELECT 'orders_placed' AS source_scope, COUNT(*) AS record_count,
       MIN(placed_at) AS earliest_ts, MAX(placed_at) AS latest_ts
FROM dbt_dev_staging.stg_orders
UNION ALL
SELECT 'gps_observations', COUNT(*), MIN(ping_timestamp), MAX(ping_timestamp)
FROM dbt_dev_staging.stg_driver_gps_pings
UNION ALL
SELECT 'scheduled_shift_bounds', COUNT(*), MIN(shift_start_ts), MAX(shift_end_ts)
FROM dbt_dev_staging.stg_courier_shifts_incentives
UNION ALL
SELECT 'gps_allocated_intervals', COUNT(*), MIN(segment_start), MAX(segment_end)
FROM dbt_dev_intermediate.int_courier_order_cost_segments
WHERE segment_cost_status = 'allocated'
ORDER BY source_scope;
