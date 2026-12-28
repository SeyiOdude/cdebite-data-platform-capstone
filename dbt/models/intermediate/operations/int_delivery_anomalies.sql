-- Grain: order_id + stage_name. Exactly one selected benchmark or a missing-history flag.
-- A deviation is a diagnostic signal, not attribution of blame or a contractual SLA.
WITH candidates AS (
    SELECT s.*,
        b.benchmark_scope, b.scope_priority, b.sample_count,
        b.last_training_delivery_at, b.p50_seconds, b.p90_seconds,
        ROW_NUMBER() OVER (
            PARTITION BY s.order_id, s.stage_name ORDER BY b.scope_priority NULLS LAST
        ) AS candidate_rank
    FROM {{ ref('int_delivery_stage_observations') }} s
    LEFT JOIN {{ ref('int_delivery_benchmarks') }} b
      ON s.benchmark_week = b.benchmark_week
     AND s.stage_name = b.stage_name AND s.hour_band = b.hour_band
     AND s.duration_seconds IS NOT NULL
     AND b.sample_count >= {{ var('delivery_benchmark_min_samples', 20) }}
     AND (
        (b.scope_priority = 1 AND s.city_key = b.city_group
            AND s.cuisine_key = b.cuisine_group AND s.distance_band = b.distance_group)
        OR (b.scope_priority = 2 AND s.city_key = b.city_group)
        OR b.scope_priority = 3
     )
)
SELECT order_id, order_status, stage_name, benchmark_week,
    city_key, cuisine_key, hour_band, distance_band, chronology_valid,
    duration_seconds, benchmark_scope, sample_count, last_training_delivery_at,
    p50_seconds, p90_seconds,
    duration_seconds - p50_seconds AS deviation_from_p50_seconds,
    CASE
        WHEN duration_seconds IS NULL THEN 'unmeasurable_stage'
        WHEN sample_count IS NULL THEN 'insufficient_history'
        WHEN duration_seconds > p90_seconds THEN 'above_historical_p90'
        ELSE 'within_historical_p90'
    END AS benchmark_status
FROM candidates
WHERE candidate_rank = 1
