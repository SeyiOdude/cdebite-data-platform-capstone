-- Grain: one order_item_id. No order-level amounts repeated across item rows.
SELECT i.order_item_id,i.order_id,o.user_id,o.restaurant_id,o.order_date,
    CAST(i.created_at AS DATE) AS item_created_date,i.item_name,i.item_category,i.quantity,
    i.unit_price,i.line_total
FROM {{ ref('stg_order_items') }} i
LEFT JOIN {{ ref('fact_orders') }} o ON i.order_id=o.order_id
