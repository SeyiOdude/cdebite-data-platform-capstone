-- Eligible orders must balance platform revenue and restaurant food proceeds.
-- No revenue on non-delivered orders; unresolved orders stay NULL.
SELECT order_id, revenue_status FROM {{ ref('int_order_revenue') }}
WHERE
    (revenue_status = 'eligible' AND (
        platform_revenue IS NULL OR restaurant_food_proceeds IS NULL
        OR ABS(platform_revenue + restaurant_food_proceeds - total_amount) > 0.01
        OR ABS(commission_revenue - ROUND((subtotal_amount - discount_amount) * commission_pct / 100.0, 2)) > 0.0001
    ))
    OR (revenue_status = 'not_delivered' AND (platform_revenue IS NULL OR platform_revenue <> 0))
    OR (revenue_status NOT IN ('eligible','not_delivered') AND platform_revenue IS NOT NULL)
