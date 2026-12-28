-- Grain: courier_id + segment_start. Conservative observed-time estimate.
-- Only consecutive observations of the same linked order, and short gaps.
-- The cap is a proposed modelling parameter, not a known GPS sampling SLA.
-- Reject simultaneous conflicting observations and ambiguous shift matches.
WITH moments AS (
    SELECT
        courier_id,
        ping_timestamp,
        COUNT(*) AS observation_count,
        CASE WHEN COUNT(*) = 1 THEN MAX(order_id) END AS order_id
    FROM {{ ref('stg_driver_gps_pings') }}
    WHERE courier_id IS NOT NULL AND ping_timestamp IS NOT NULL
    GROUP BY courier_id, ping_timestamp
),
edges AS (
    SELECT courier_id, ping_timestamp AS segment_start, order_id,
        LEAD(ping_timestamp) OVER (PARTITION BY courier_id ORDER BY ping_timestamp) AS segment_end,
        LEAD(order_id) OVER (PARTITION BY courier_id ORDER BY ping_timestamp) AS next_order_id
    FROM moments
),
observed AS (
    SELECT e.courier_id, e.order_id, e.segment_start, e.segment_end,
        DATEDIFF(second, e.segment_start, e.segment_end) AS observed_seconds
    FROM edges e
    JOIN {{ ref('stg_orders') }} o
        ON e.order_id = o.order_id AND e.courier_id = o.courier_id
    WHERE e.order_id = e.next_order_id
        AND DATEDIFF(second, e.segment_start, e.segment_end)
            BETWEEN 1 AND {{ var('courier_max_ping_gap_seconds', 300) }}
        AND e.segment_start >= o.placed_at
        AND e.segment_end <= CASE
            WHEN o.order_status = 'delivered' THEN o.delivered_at
            WHEN o.order_status = 'cancelled' THEN o.cancelled_at
            ELSE o.updated_at END
),
shift_matches AS (
    SELECT o.courier_id, o.order_id, o.segment_start, o.segment_end, o.observed_seconds,
        COUNT(s.shift_id) AS intersecting_shifts,
        MAX(CASE WHEN o.segment_start >= s.shift_start_ts
                 AND o.segment_end <= s.shift_end_ts
                 AND s.shift_cost_status = 'estimated_from_schedule'
                 THEN s.shift_id END) AS eligible_shift_id,
        MAX(CASE WHEN o.segment_start >= s.shift_start_ts
                 AND o.segment_end <= s.shift_end_ts
                 AND s.shift_cost_status = 'estimated_from_schedule'
                 THEN s.valid_hourly_rate END) AS eligible_hourly_rate
    FROM observed o
    LEFT JOIN {{ ref('int_courier_shift_costs') }} s
        ON o.courier_id = s.courier_id
        AND o.segment_start < s.shift_end_ts AND o.segment_end > s.shift_start_ts
    GROUP BY o.courier_id, o.order_id, o.segment_start, o.segment_end, o.observed_seconds
)
SELECT
    courier_id, order_id, segment_start, segment_end, observed_seconds,
    intersecting_shifts,
    CASE WHEN intersecting_shifts = 1 THEN eligible_shift_id END AS shift_id,
    CASE WHEN intersecting_shifts = 1 AND eligible_shift_id IS NOT NULL
        THEN CAST(observed_seconds * eligible_hourly_rate / 3600.0 AS DECIMAL(28,6))
    END AS observed_base_cost,
    CASE WHEN intersecting_shifts = 0 THEN 'no_overlapping_shift'
         WHEN intersecting_shifts > 1 THEN 'ambiguous_shift'
         WHEN eligible_shift_id IS NULL THEN 'partial_or_invalid_shift'
         ELSE 'allocated' END AS segment_cost_status
FROM shift_matches
