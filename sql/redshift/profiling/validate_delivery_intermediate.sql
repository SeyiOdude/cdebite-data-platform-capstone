-- Read-only diagnostics for the dev intermediate schema.
SELECT 'order_grain' AS metric, CAST(COUNT(*) AS DECIMAL(28,4)) AS metric_value
FROM dbt_dev_intermediate.int_delivery_timings
UNION ALL
SELECT 'stage_grain', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_stage_observations
UNION ALL
SELECT 'anomaly_grain', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_anomalies
UNION ALL
SELECT 'chronology_invalid', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_timings WHERE NOT chronology_valid
UNION ALL
SELECT 'distance_missing', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_timings WHERE straight_line_distance_km IS NULL
UNION ALL
SELECT 'cancellation:' || cancellation_last_observed_stage, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_timings WHERE order_status = 'cancelled'
GROUP BY cancellation_last_observed_stage
UNION ALL
SELECT 'benchmark_status:' || benchmark_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_anomalies GROUP BY benchmark_status
UNION ALL
SELECT 'benchmark_scope:' || COALESCE(benchmark_scope, 'none'), CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_anomalies GROUP BY benchmark_scope
UNION ALL
SELECT 'stage:' || stage_name || ':above_p90', CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_delivery_anomalies WHERE benchmark_status = 'above_historical_p90'
GROUP BY stage_name
UNION ALL
SELECT 'pickup_coverage:' || pickup_coverage_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_order_shift_coverage GROUP BY pickup_coverage_status
UNION ALL
SELECT 'coverage_hour:' || hourly_coverage_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_courier_coverage_hourly GROUP BY hourly_coverage_status
UNION ALL
SELECT 'placed_orders_in_city_hour_coverage', CAST(SUM(placed_order_count) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_courier_coverage_hourly
ORDER BY metric;
