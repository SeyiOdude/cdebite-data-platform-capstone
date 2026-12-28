-- Grain: exactly one row per staged order.
-- Join only order-grain aggregates and contexts, never transaction children.
-- Differences are recorded comparisons, not proof of receivables, settlement,
-- or recognized profit. A cent tolerance is exploratory.
WITH order_context AS (
    SELECT
        o.order_id,
        o.user_id,
        o.restaurant_id,
        o.courier_id,
        o.promo_code,
        o.order_status,
        CAST(o.placed_at AS DATE) AS order_date,
        o.placed_at,
        o.preparing_at,
        o.picked_up_at,
        o.delivered_at,
        o.cancelled_at,
        o.updated_at,
        o.subtotal_amount,
        o.discount_amount,
        o.delivery_fee,
        o.total_amount,
        o.delivery_latitude,
        o.delivery_longitude,
        r.city AS restaurant_city,

        COALESCE(i.item_line_count, 0) AS item_line_count,
        COALESCE(i.item_quantity, 0) AS item_quantity,
        COALESCE(i.item_line_total, CAST(0 AS DECIMAL(28,4))) AS item_line_total,
        CASE WHEN i.order_id IS NOT NULL
             THEN i.item_line_total - o.subtotal_amount END AS item_subtotal_difference,

        COALESCE(p.payment_attempt_count, 0) AS payment_attempt_count,
        COALESCE(p.succeeded_payment_count, 0) AS succeeded_payment_count,
        COALESCE(p.failed_payment_count, 0) AS failed_payment_count,
        COALESCE(p.payment_currency_count, 0) AS payment_currency_count,
        p.payment_currency,
        CASE WHEN p.order_id IS NULL THEN CAST(0 AS DECIMAL(28,4))
             ELSE p.recorded_succeeded_amount END AS recorded_succeeded_amount,
        CASE WHEN p.succeeded_payment_count > 0
                   AND p.payment_currency = 'EUR'
             THEN p.recorded_succeeded_amount - o.total_amount END AS payment_total_difference,

        COALESCE(f.support_ticket_count, 0) AS support_ticket_count,
        COALESCE(f.approved_ticket_count, 0) AS approved_ticket_count,
        COALESCE(f.pending_ticket_count, 0) AS pending_ticket_count,
        COALESCE(f.approved_refund_amount, CAST(0 AS DECIMAL(28,4))) AS approved_refund_amount,
        COALESCE(f.pending_refund_amount, CAST(0 AS DECIMAL(28,4))) AS pending_refund_amount,

        c.contract_id,
        c.commission_pct,
        c.contract_match_count,
        c.contract_match_status,
        m.campaign_promo_id,
        m.candidate_discount_type,
        m.candidate_discount_value,
        m.promo_code_match_count,
        m.promo_context_match_count,
        m.promo_match_status
    FROM {{ ref('stg_orders') }} AS o
    LEFT JOIN {{ ref('stg_restaurants') }} AS r ON o.restaurant_id = r.restaurant_id
    LEFT JOIN {{ ref('int_order_item_totals') }} AS i ON o.order_id = i.order_id
    LEFT JOIN {{ ref('int_order_payment_totals') }} AS p ON o.order_id = p.order_id
    LEFT JOIN {{ ref('int_order_refund_totals') }} AS f ON o.order_id = f.order_id
    LEFT JOIN {{ ref('int_order_contract_match') }} AS c ON o.order_id = c.order_id
    LEFT JOIN {{ ref('int_order_promo_match') }} AS m ON o.order_id = m.order_id
)

SELECT
    *,
    CASE
        WHEN item_line_count = 0 THEN 'no_items'
        WHEN ABS(item_subtotal_difference) <= 0.01 THEN 'match_within_cent'
        WHEN item_subtotal_difference < -0.01 THEN 'items_below_subtotal'
        ELSE 'items_above_subtotal'
    END AS item_reconciliation_status,
    CASE
        WHEN payment_attempt_count = 0 THEN 'no_attempt'
        WHEN payment_currency IS NULL OR payment_currency <> 'EUR' THEN 'currency_not_comparable'
        WHEN succeeded_payment_count = 0 THEN 'no_success'
        WHEN ABS(payment_total_difference) <= 0.01 THEN 'match_within_cent'
        WHEN payment_total_difference < -0.01 THEN 'recorded_below_total'
        ELSE 'recorded_above_total'
    END AS payment_reconciliation_status,
    DATEDIFF(second, placed_at, delivered_at) AS order_to_delivery_seconds,
    DATEDIFF(second, preparing_at, picked_up_at) AS preparing_to_pickup_seconds,
    DATEDIFF(second, picked_up_at, delivered_at) AS pickup_to_delivery_seconds
FROM order_context
