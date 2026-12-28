-- Grain: one unmatched support ticket. Preserve original value and approval status.
-- Do not invent an order match; use ticket creation date for exception reporting.
SELECT f.ticket_id, f.order_id AS referenced_order_id, f.created_at,
    CAST(f.created_at AS DATE) AS ticket_date, f.status, f.reason, f.refund_amount,
    CASE WHEN f.status = 'approved' THEN f.refund_amount ELSE 0 END AS approved_unreconciled_cost,
    CASE WHEN f.status = 'pending' THEN f.refund_amount ELSE 0 END AS pending_unreconciled_exposure
FROM {{ ref('stg_support_refunds_disputes') }} f
LEFT JOIN {{ ref('stg_orders') }} o ON f.order_id = o.order_id
WHERE o.order_id IS NULL
