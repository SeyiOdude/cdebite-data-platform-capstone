WITH order_grain AS (
    SELECT COUNT(*) AS n, COUNT(DISTINCT order_id) AS distinct_n
    FROM {{ ref('stg_orders') }}
),
timing_grain AS (
    SELECT COUNT(*) AS n, COUNT(DISTINCT order_id) AS distinct_n
    FROM {{ ref('int_delivery_timings') }}
),
stage_grain AS (
    SELECT COUNT(*) AS n FROM {{ ref('int_delivery_stage_observations') }}
),
anomaly_grain AS (
    SELECT COUNT(*) AS n FROM {{ ref('int_delivery_anomalies') }}
),
shift_grain AS (
    SELECT COUNT(*) AS n, COUNT(DISTINCT order_id) AS distinct_n
    FROM {{ ref('int_order_shift_coverage') }}
),
demand_base AS (
    SELECT COUNT(*) AS n FROM {{ ref('int_delivery_timings') }}
    WHERE city_key IS NOT NULL AND demand_hour IS NOT NULL
),
hourly_demand AS (
    SELECT COALESCE(SUM(placed_order_count),0) AS n FROM {{ ref('int_courier_coverage_hourly') }}
)
SELECT 'order_grain' AS failed_check FROM order_grain o CROSS JOIN timing_grain t
WHERE o.n <> t.n OR t.n <> t.distinct_n
UNION ALL
SELECT 'stage_grain' FROM order_grain o CROSS JOIN stage_grain s CROSS JOIN anomaly_grain a
WHERE s.n <> 4 * o.n OR a.n <> s.n
UNION ALL
SELECT 'shift_coverage_grain' FROM order_grain o CROSS JOIN shift_grain s
WHERE o.n <> s.n OR s.n <> s.distinct_n
UNION ALL
SELECT 'hourly_demand_conservation' FROM demand_base b CROSS JOIN hourly_demand h WHERE b.n <> h.n
