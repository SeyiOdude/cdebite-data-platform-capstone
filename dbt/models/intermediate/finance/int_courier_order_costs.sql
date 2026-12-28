-- Grain: one row per staged order, including failed deliveries.
-- Absence of an allocated segment is NOT evidence of no delivery expense.
WITH costs AS (
    SELECT order_id,
        SUM(observed_seconds) AS observed_order_seconds,
        SUM(CASE WHEN segment_cost_status = 'allocated'
                 THEN observed_seconds ELSE 0 END) AS allocated_seconds,
        COUNT(CASE WHEN segment_cost_status <> 'allocated' THEN 1 END) AS unresolved_segment_count,
        SUM(observed_base_cost) AS observed_base_cost
    FROM {{ ref('int_courier_order_cost_segments') }}
    GROUP BY order_id
),
-- A candidate bonus rate is visible, but the peak-eligibility rule is missing.
-- Do not classify it as earned remuneration.
bonus_candidates AS (
    SELECT o.order_id, COUNT(s.shift_id) AS completion_shift_count,
        CASE WHEN COUNT(s.shift_id) = 1
            THEN MAX(CASE WHEN s.peak_bonus_per_order >= 0 THEN s.peak_bonus_per_order END)
        END AS candidate_peak_bonus_rate
    FROM {{ ref('stg_orders') }} o
    LEFT JOIN {{ ref('int_courier_shift_costs') }} s
        ON o.courier_id = s.courier_id AND o.order_status = 'delivered'
        AND o.delivered_at >= s.shift_start_ts AND o.delivered_at < s.shift_end_ts
    GROUP BY o.order_id
)
SELECT o.order_id, o.courier_id, o.order_status,
    COALESCE(c.observed_order_seconds, 0) AS observed_order_seconds,
    COALESCE(c.allocated_seconds, 0) AS allocated_seconds,
    COALESCE(c.unresolved_segment_count, 0) AS unresolved_segment_count,
    c.observed_base_cost,
    b.completion_shift_count,
    b.candidate_peak_bonus_rate,
    CASE WHEN c.observed_base_cost IS NULL THEN 'no_allocated_observation'
         WHEN c.unresolved_segment_count > 0 THEN 'partially_allocated'
         ELSE 'observed_estimate_only' END AS order_cost_status
FROM {{ ref('stg_orders') }} o
LEFT JOIN costs c ON o.order_id = c.order_id
LEFT JOIN bonus_candidates b ON o.order_id = b.order_id
