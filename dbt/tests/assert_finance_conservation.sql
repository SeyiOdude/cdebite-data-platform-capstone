-- Returns rows only when a financial or grain invariant is violated.
WITH baseline AS (
    SELECT COUNT(*) AS orders, SUM(total_amount) AS order_total
    FROM {{ ref('stg_orders') }}
),
profit AS (
    SELECT COUNT(*) AS orders, SUM(total_amount) AS order_total,
        SUM(COALESCE(observed_courier_base_cost, 0)) AS allocated_cost,
        SUM(approved_refund_amount) AS matched_refunds
    FROM {{ ref('int_order_profitability') }}
),
shifts AS (
    SELECT SUM(allocated_base_cost) AS allocated_cost
    FROM {{ ref('int_courier_capacity_costs') }}
),
refunds AS (
    SELECT COALESCE(SUM(CASE WHEN status = 'approved' THEN refund_amount ELSE 0 END), 0) AS approved_cost
    FROM {{ ref('stg_support_refunds_disputes') }}
),
unmatched AS (
    SELECT COALESCE(SUM(approved_unreconciled_cost), 0) AS approved_cost
    FROM {{ ref('int_unreconciled_refund_costs') }}
)
SELECT 'order_grain_or_value' AS failed_check
FROM baseline b CROSS JOIN profit p
WHERE b.orders <> p.orders OR ABS(b.order_total - p.order_total) > 0.0001
UNION ALL
SELECT 'courier_allocation_conservation' AS failed_check
FROM profit p CROSS JOIN shifts s
WHERE ABS(p.allocated_cost - s.allocated_cost) > 0.01
UNION ALL
SELECT 'shift_capacity_exceeded' AS failed_check
FROM {{ ref('int_courier_capacity_costs') }}
WHERE allocated_seconds > scheduled_seconds OR unallocated_capacity_cost < -0.01
UNION ALL
SELECT 'refund_conservation' AS failed_check
FROM profit p CROSS JOIN refunds r CROSS JOIN unmatched u
WHERE ABS(r.approved_cost - p.matched_refunds - u.approved_cost) > 0.01
