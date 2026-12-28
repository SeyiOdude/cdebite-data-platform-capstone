-- Grain: one row per referenced order ID, including orphan support tickets.
-- Approval does not establish that money was actually disbursed.
WITH refund_totals AS (
    SELECT
        order_id,
        COUNT(*) AS support_ticket_count,
        COUNT(CASE WHEN status = 'approved' THEN 1 END) AS approved_ticket_count,
        COUNT(CASE WHEN status = 'pending' THEN 1 END) AS pending_ticket_count,
        CAST(SUM(CASE WHEN status = 'approved' THEN refund_amount ELSE 0 END)
             AS DECIMAL(28,4)) AS approved_refund_amount,
        CAST(SUM(CASE WHEN status = 'pending' THEN refund_amount ELSE 0 END)
             AS DECIMAL(28,4)) AS pending_refund_amount
    FROM {{ ref('stg_support_refunds_disputes') }}
    GROUP BY order_id
)

SELECT
    r.order_id,
    r.support_ticket_count,
    r.approved_ticket_count,
    r.pending_ticket_count,
    r.approved_refund_amount,
    r.pending_refund_amount,
    CASE WHEN o.order_id IS NOT NULL THEN TRUE ELSE FALSE END AS has_matching_order
FROM refund_totals AS r
LEFT JOIN {{ ref('stg_orders') }} AS o ON r.order_id = o.order_id
