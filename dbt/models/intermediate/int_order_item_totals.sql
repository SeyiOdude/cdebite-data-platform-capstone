-- Grain: one row per order with at least one item.
SELECT
    order_id,
    COUNT(*) AS item_line_count,
    SUM(quantity) AS item_quantity,
    CAST(SUM(line_total) AS DECIMAL(28,4)) AS item_line_total
FROM {{ ref('stg_order_items') }}
GROUP BY order_id
