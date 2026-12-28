-- Grain: one staged order. Estimated contribution, not certified net profit.
-- Approved refunds are treated as platform-borne costs; pending refunds separate.
-- Missing courier estimates remain NULL; partial contribution is explicitly labelled.
SELECT r.*,
    c.observed_order_seconds,
    c.allocated_seconds,
    c.unresolved_segment_count,
    c.observed_base_cost AS observed_courier_base_cost,
    c.order_cost_status,
    c.completion_shift_count,
    c.candidate_peak_bonus_rate,
    CAST(r.platform_revenue - r.approved_refund_amount AS DECIMAL(28,4))
        AS contribution_before_courier_cost,
    CAST(r.platform_revenue - r.approved_refund_amount
        - COALESCE(c.observed_base_cost, 0) AS DECIMAL(28,4))
        AS contribution_after_known_direct_costs,
    'estimated_excludes_unobserved_costs_and_bonuses' AS contribution_basis
FROM {{ ref('int_order_revenue') }} r
LEFT JOIN {{ ref('int_courier_order_costs') }} c ON r.order_id = c.order_id
