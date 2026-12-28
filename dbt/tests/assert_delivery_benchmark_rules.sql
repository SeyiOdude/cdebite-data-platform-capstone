-- Never train on a delivery that completed in the scoring week or later.
-- Flag invalid samples, unexpected duplicate keys and unsupported benchmark assignments.
SELECT 'benchmark_history' AS failed_check
FROM {{ ref('int_delivery_benchmarks') }}
WHERE last_training_delivery_at >= benchmark_week
   OR first_training_delivery_at < DATEADD(day,-28,benchmark_week)
   OR sample_count <= 0 OR p50_seconds < 0 OR p90_seconds < p50_seconds
UNION ALL
SELECT 'benchmark_assignment'
FROM {{ ref('int_delivery_anomalies') }}
WHERE (benchmark_scope IS NOT NULL AND (sample_count < {{ var('delivery_benchmark_min_samples', 20) }}
    OR last_training_delivery_at >= benchmark_week OR duration_seconds IS NULL))
    OR (duration_seconds < 0)
    OR (benchmark_status = 'above_historical_p90' AND duration_seconds <= p90_seconds)
    OR (benchmark_status = 'within_historical_p90' AND duration_seconds > p90_seconds)
UNION ALL
SELECT 'benchmark_duplicate_key'
FROM {{ ref('int_delivery_benchmarks') }}
GROUP BY benchmark_week, stage_name, benchmark_scope, city_group, cuisine_group, distance_group, hour_band
HAVING COUNT(*) <> 1
