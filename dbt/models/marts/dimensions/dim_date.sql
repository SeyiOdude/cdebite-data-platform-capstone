-- Grain: calendar_date; use role-playing joins for placement, payment, ticket,
-- session, shift start/end, delivery and cancellation dates. No fabricated records.
-- Build a continuous range spanning observed fact date roles; 100,000 day safety ceiling.
WITH date_bounds AS (
    SELECT MIN(placed_at) AS earliest_ts,MAX(placed_at) AS latest_ts FROM {{ ref('stg_orders') }}
    UNION ALL SELECT MIN(delivered_at),MAX(delivered_at) FROM {{ ref('stg_orders') }}
    UNION ALL SELECT MIN(cancelled_at),MAX(cancelled_at) FROM {{ ref('stg_orders') }}
    UNION ALL SELECT MIN(created_at),MAX(created_at) FROM {{ ref('stg_order_items') }}
    UNION ALL SELECT MIN(created_at),MAX(created_at) FROM {{ ref('stg_payments') }}
    UNION ALL SELECT MIN(created_at),MAX(created_at) FROM {{ ref('stg_support_refunds_disputes') }}
    UNION ALL SELECT MIN(shift_start_ts),MAX(shift_start_ts) FROM {{ ref('stg_courier_shifts_incentives') }}
    UNION ALL SELECT MIN(shift_end_ts),MAX(shift_end_ts) FROM {{ ref('stg_courier_shifts_incentives') }}
    UNION ALL SELECT MIN(event_timestamp),MAX(event_timestamp) FROM {{ ref('stg_app_events') }}
),
bounds AS (
    SELECT CAST(MIN(earliest_ts) AS DATE) AS first_date,CAST(MAX(latest_ts) AS DATE) AS last_date
    FROM date_bounds
),
digits AS (
    SELECT 0 AS d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
    UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9
),
day_offsets AS (
    SELECT a.d + 10*b.d + 100*c.d + 1000*e.d + 10000*f.d AS day_number
    FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits e CROSS JOIN digits f
),
calendar_days AS (
    SELECT CAST(DATEADD(day,n.day_number,b.first_date) AS DATE) AS calendar_date
    FROM day_offsets n CROSS JOIN bounds b
    WHERE n.day_number <= DATEDIFF(day,b.first_date,b.last_date)
)
SELECT calendar_date,
    CAST(TO_CHAR(calendar_date,'YYYYMMDD') AS INTEGER) AS date_key,
    CAST(EXTRACT(year FROM calendar_date) AS INTEGER) AS calendar_year,
    CAST(EXTRACT(quarter FROM calendar_date) AS INTEGER) AS calendar_quarter,
    CAST(EXTRACT(month FROM calendar_date) AS INTEGER) AS calendar_month,
    CAST(EXTRACT(day FROM calendar_date) AS INTEGER) AS day_of_month,
    CAST(EXTRACT(dow FROM calendar_date) AS INTEGER) AS day_of_week,
    CAST(DATE_TRUNC('week',calendar_date) AS DATE) AS week_start_date,
    CAST(DATE_TRUNC('month',calendar_date) AS DATE) AS month_start_date,
    CASE WHEN EXTRACT(dow FROM calendar_date) IN (0,6) THEN TRUE ELSE FALSE END AS is_weekend
FROM calendar_days
