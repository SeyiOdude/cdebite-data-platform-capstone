-- Grain: one scheduled shift. Residual capacity includes idle AND unobserved time.
-- Do not equate the residual to true idle time; do not charge it again to orders.
WITH allocated AS (
    SELECT shift_id, SUM(observed_seconds) AS allocated_seconds,
        SUM(observed_base_cost) AS allocated_base_cost
    FROM {{ ref('int_courier_order_cost_segments') }}
    WHERE segment_cost_status = 'allocated'
    GROUP BY shift_id
),
shift_overlap_counts AS (
    SELECT a.shift_id, COUNT(b.shift_id) AS overlapping_shift_count
    FROM {{ ref('int_courier_shift_costs') }} a
    LEFT JOIN {{ ref('int_courier_shift_costs') }} b
        ON a.courier_id = b.courier_id AND a.shift_id <> b.shift_id
        AND a.shift_start_ts < b.shift_end_ts AND a.shift_end_ts > b.shift_start_ts
    GROUP BY a.shift_id
)
SELECT s.*,
    o.overlapping_shift_count,
    COALESCE(a.allocated_seconds, 0) AS allocated_seconds,
    COALESCE(a.allocated_base_cost, CAST(0 AS DECIMAL(28,6))) AS allocated_base_cost,
    s.scheduled_seconds - COALESCE(a.allocated_seconds, 0) AS unallocated_seconds,
    s.scheduled_base_cost - COALESCE(a.allocated_base_cost, 0) AS unallocated_capacity_cost,
    CASE WHEN s.scheduled_seconds > 0
        THEN CAST(COALESCE(a.allocated_seconds, 0) * 1.0 / s.scheduled_seconds AS DECIMAL(18,6))
    END AS observed_allocation_ratio
FROM {{ ref('int_courier_shift_costs') }} s
LEFT JOIN allocated a ON s.shift_id = a.shift_id
LEFT JOIN shift_overlap_counts o ON s.shift_id = o.shift_id
