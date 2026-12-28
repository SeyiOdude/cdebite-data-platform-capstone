-- Grain: one staged order. Shift overlap is tested at observed milestones.
-- Placement is not assignment; matching a schedule is not proof of active attendance.
WITH matches AS (
    SELECT o.order_id,
        COUNT(CASE WHEN o.placed_at >= s.shift_start_ts AND o.placed_at < s.shift_end_ts
            THEN s.shift_id END) AS shifts_at_placement,
        COUNT(CASE WHEN o.picked_up_at >= s.shift_start_ts AND o.picked_up_at < s.shift_end_ts
            THEN s.shift_id END) AS shifts_at_pickup,
        COUNT(CASE WHEN o.delivered_at >= s.shift_start_ts AND o.delivered_at < s.shift_end_ts
            THEN s.shift_id END) AS shifts_at_delivery
    FROM {{ ref('int_delivery_timings') }} o
    LEFT JOIN {{ ref('int_courier_shift_costs') }} s
        ON o.courier_id = s.courier_id AND s.scheduled_seconds > 0
        AND ((o.placed_at >= s.shift_start_ts AND o.placed_at < s.shift_end_ts)
          OR (o.picked_up_at >= s.shift_start_ts AND o.picked_up_at < s.shift_end_ts)
          OR (o.delivered_at >= s.shift_start_ts AND o.delivered_at < s.shift_end_ts))
    GROUP BY o.order_id
),
segment_counts AS (
    SELECT order_id,
        COUNT(*) AS candidate_segment_count,
        COUNT(CASE WHEN segment_cost_status = 'allocated' THEN 1 END) AS allocated_segment_count,
        COUNT(CASE WHEN segment_cost_status = 'no_overlapping_shift' THEN 1 END) AS no_shift_segment_count,
        COUNT(CASE WHEN segment_cost_status = 'ambiguous_shift' THEN 1 END) AS ambiguous_segment_count,
        COUNT(CASE WHEN segment_cost_status = 'partial_or_invalid_shift' THEN 1 END) AS partial_or_invalid_segment_count
    FROM {{ ref('int_courier_order_cost_segments') }}
    GROUP BY order_id
)
SELECT o.order_id, o.courier_id, o.order_status, o.city_key, o.placed_at,
    m.shifts_at_placement, m.shifts_at_pickup, m.shifts_at_delivery,
    CASE WHEN o.courier_id IS NULL THEN 'no_courier_recorded'
        WHEN o.picked_up_at IS NULL OR NOT o.chronology_valid THEN 'pickup_not_valid_or_observed'
        WHEN m.shifts_at_pickup = 0 THEN 'no_scheduled_shift_at_pickup'
        WHEN m.shifts_at_pickup = 1 THEN 'one_scheduled_shift_at_pickup'
        ELSE 'multiple_scheduled_shifts_at_pickup' END AS pickup_coverage_status,
    COALESCE(c.candidate_segment_count, 0) AS candidate_segment_count,
    COALESCE(c.allocated_segment_count, 0) AS allocated_segment_count,
    COALESCE(c.no_shift_segment_count, 0) AS no_shift_segment_count,
    COALESCE(c.ambiguous_segment_count, 0) AS ambiguous_segment_count,
    COALESCE(c.partial_or_invalid_segment_count, 0) AS partial_or_invalid_segment_count
FROM {{ ref('int_delivery_timings') }} o
JOIN matches m ON o.order_id = m.order_id
LEFT JOIN segment_counts c ON o.order_id = c.order_id
