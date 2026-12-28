-- Grain: one available snapshot. Compute from facts, not a raw cross-grain join.
-- Shift base cost deducted once, including allocated + unallocated capacity.
-- Matched and orphan approved refunds deducted once from support-ticket fact.
WITH order_totals AS (
    SELECT COUNT(*) AS order_count,
        COUNT(CASE WHEN revenue_status='eligible' THEN 1 END) AS eligible_order_count,
        COUNT(CASE WHEN platform_revenue IS NULL THEN 1 END) AS unresolved_revenue_orders,
        SUM(platform_revenue) AS platform_revenue,
        SUM(commission_revenue) AS commission_revenue,
        SUM(delivery_fee_revenue) AS delivery_fee_revenue
    FROM {{ ref('fact_orders') }}
),
shift_totals AS (
    SELECT COUNT(*) AS scheduled_shift_count,SUM(scheduled_base_cost) AS known_scheduled_base_cost,
        SUM(allocated_base_cost) AS allocated_base_cost,SUM(unallocated_capacity_cost) AS unallocated_capacity_cost,
        COUNT(CASE WHEN scheduled_base_cost IS NULL THEN 1 END) AS unresolved_shift_count,
        COUNT(CASE WHEN overlapping_shift_count>0 THEN 1 END) AS overlap_flagged_shift_count
    FROM {{ ref('fact_courier_shifts') }}
),
ticket_totals AS (
    SELECT COALESCE(SUM(CASE WHEN has_matching_order THEN approved_refund_cost ELSE 0 END),0) AS matched_approved_refunds,
        COALESCE(SUM(CASE WHEN NOT has_matching_order THEN approved_refund_cost ELSE 0 END),0) AS unmatched_approved_refunds,
        COALESCE(SUM(pending_refund_exposure),0) AS pending_refund_exposure
    FROM {{ ref('fact_support_tickets') }}
)
SELECT 'available_snapshot' AS reporting_scope,o.*,s.*,t.*,
    CAST(o.platform_revenue-s.known_scheduled_base_cost-t.matched_approved_refunds-t.unmatched_approved_refunds
        AS DECIMAL(28,4)) AS estimated_contribution_after_known_capacity_and_refunds,
    'provisional_common_currency_scope_and_known_costs_only' AS contribution_basis
FROM order_totals o CROSS JOIN shift_totals s CROSS JOIN ticket_totals t
