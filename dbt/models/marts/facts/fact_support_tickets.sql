-- Grain: one support ticket. Raw referenced order retained even for orphans.
-- Approved costs are analytical, not payout evidence; reason text kept out of general marts.
SELECT f.ticket_id,f.order_id AS referenced_order_id,o.order_id AS linked_order_id,
    o.user_id,o.restaurant_id,CAST(f.created_at AS DATE) AS ticket_date,f.created_at,
    f.status AS ticket_status,f.refund_amount,
    CASE WHEN o.order_id IS NOT NULL THEN TRUE ELSE FALSE END AS has_matching_order,
    CASE WHEN f.status='approved' THEN f.refund_amount ELSE 0 END AS approved_refund_cost,
    CASE WHEN f.status='pending' THEN f.refund_amount ELSE 0 END AS pending_refund_exposure
FROM {{ ref('stg_support_refunds_disputes') }} f
LEFT JOIN {{ ref('fact_orders') }} o ON f.order_id=o.order_id
