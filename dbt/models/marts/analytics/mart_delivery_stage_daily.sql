-- Grain: placement date + restaurant city + cuisine + lifecycle stage.
-- Anomaly denominator is benchmarked, measurable observations; missing history separate.
SELECT order_date,restaurant_city_key,cuisine_key,stage_name,
    COUNT(*) AS stage_rows,COUNT(duration_seconds) AS measured_stage_rows,
    COUNT(CASE WHEN benchmark_status IN ('above_historical_p90','within_historical_p90') THEN 1 END) AS scored_stage_rows,
    COUNT(CASE WHEN benchmark_status='above_historical_p90' THEN 1 END) AS above_p90_rows,
    COUNT(CASE WHEN benchmark_status='insufficient_history' THEN 1 END) AS insufficient_history_rows,
    COUNT(CASE WHEN benchmark_status='unmeasurable_stage' THEN 1 END) AS unmeasurable_stage_rows,
    SUM(duration_seconds) AS measured_duration_seconds,
    AVG(CAST(duration_seconds AS DECIMAL(18,4))) AS avg_measured_duration_seconds,
    CAST(COUNT(CASE WHEN benchmark_status='above_historical_p90' THEN 1 END)*1.0 /
        NULLIF(COUNT(CASE WHEN benchmark_status IN ('above_historical_p90','within_historical_p90') THEN 1 END),0)
        AS DECIMAL(18,6)) AS above_p90_rate_among_scored
FROM {{ ref('fact_delivery_stages') }}
GROUP BY order_date,restaurant_city_key,cuisine_key,stage_name
