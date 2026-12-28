-- Grain: scoring week + scope + city/cuisine/distance/hour + stage_name.
-- Previous 28 calendar days by delivery completion; exclude scoring-week/future data.
-- Exact group is preferred, then city+hour, then global+hour.
-- All percentiles sort on the SAME metric to avoid Redshift's sort-based aggregate conflict.
WITH scoring_weeks AS (
    SELECT DISTINCT benchmark_week FROM {{ ref('int_delivery_timings') }}
    WHERE benchmark_week IS NOT NULL
),
benchmark_scopes AS (
    SELECT 'city_cuisine_distance_hour' AS benchmark_scope, 1 AS scope_priority
    UNION ALL SELECT 'city_hour', 2
    UNION ALL SELECT 'global_hour', 3
),
training_rows AS (
    SELECT w.benchmark_week, s.stage_name, n.benchmark_scope, n.scope_priority,
        CASE WHEN n.scope_priority <= 2 THEN s.city_key ELSE '*' END AS city_group,
        CASE WHEN n.scope_priority = 1 THEN s.cuisine_key ELSE '*' END AS cuisine_group,
        CASE WHEN n.scope_priority = 1 THEN s.distance_band ELSE '*' END AS distance_group,
        s.hour_band,
        s.delivered_at,
        CAST(s.duration_seconds AS DECIMAL(18,4)) AS metric_seconds
    FROM scoring_weeks w
    JOIN {{ ref('int_delivery_stage_observations') }} s
      ON s.delivered_at >= DATEADD(day, -28, w.benchmark_week)
     AND s.delivered_at < w.benchmark_week
     AND s.order_status = 'delivered' AND s.duration_seconds IS NOT NULL
     AND s.chronology_valid AND s.hour_band IS NOT NULL
    CROSS JOIN benchmark_scopes n
    WHERE n.scope_priority = 3
        OR (n.scope_priority = 2 AND s.city_key IS NOT NULL)
        OR (n.scope_priority = 1 AND s.city_key IS NOT NULL
            AND s.cuisine_key IS NOT NULL AND s.distance_band IS NOT NULL)
)
SELECT benchmark_week, stage_name, benchmark_scope, scope_priority,
    city_group, cuisine_group, distance_group, hour_band,
    COUNT(*) AS sample_count,
    MIN(delivered_at) AS first_training_delivery_at,
    MAX(delivered_at) AS last_training_delivery_at,
    CAST(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY metric_seconds) AS DECIMAL(18,4)) AS p50_seconds,
    CAST(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY metric_seconds) AS DECIMAL(18,4)) AS p90_seconds
FROM training_rows
GROUP BY benchmark_week, stage_name, benchmark_scope, scope_priority,
    city_group, cuisine_group, distance_group, hour_band
