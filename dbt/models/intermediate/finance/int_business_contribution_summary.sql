-- Grain: one whole-available-snapshot summary, not a month-end accounting report.
-- All known scheduled base costs are subtracted once; do not subtract allocated
-- direct costs again. Unmatched approved refunds are included once.
WITH orders AS (
    SELECT COUNT(*) AS order_count,
        COUNT(CASE WHEN revenue_status = 'eligible' THEN 1 END) AS eligible_order_count,
        COUNT(CASE WHEN platform_revenue IS NULL THEN 1 END) AS unresolved_revenue_orders,
        SUM(platform_revenue) AS recognized_platform_revenue,
        SUM(approved_refund_amount) AS matched_approved_refund_cost,
        SUM(pending_refund_amount) AS matched_pending_exposure,
        SUM(candidate_peak_bonus_rate) AS candidate_peak_bonus_exposure
    FROM {{ ref('int_order_profitability') }}
),
shifts AS (
    SELECT COUNT(*) AS scheduled_shift_count,
        COUNT(CASE WHEN scheduled_base_cost IS NULL THEN 1 END) AS unresolved_shift_count,
        COUNT(CASE WHEN overlapping_shift_count > 0 THEN 1 END) AS overlap_flagged_shift_count,
        SUM(scheduled_base_cost) AS known_scheduled_base_cost,
        SUM(allocated_base_cost) AS allocated_base_cost,
        SUM(unallocated_capacity_cost) AS unallocated_capacity_cost
    FROM {{ ref('int_courier_capacity_costs') }}
),
refunds AS (
    SELECT COUNT(*) AS unmatched_support_tickets,
        COALESCE(SUM(approved_unreconciled_cost), 0) AS unmatched_approved_refund_cost,
        COALESCE(SUM(pending_unreconciled_exposure), 0) AS unmatched_pending_exposure
    FROM {{ ref('int_unreconciled_refund_costs') }}
)
SELECT
    'available_snapshot' AS reporting_scope,
    o.*, s.*, f.*,
    CAST(o.recognized_platform_revenue - o.matched_approved_refund_cost
        - f.unmatched_approved_refund_cost - s.known_scheduled_base_cost AS DECIMAL(28,4))
        AS estimated_contribution_after_known_capacity_and_refunds,
    'provisional_excludes_bonus_gateway_tax_and_other_costs' AS contribution_basis
FROM orders o CROSS JOIN shifts s CROSS JOIN refunds f
