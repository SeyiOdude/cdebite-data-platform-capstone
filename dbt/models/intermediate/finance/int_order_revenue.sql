-- Grain: one row per staged order. Capstone policy, not certified accounting.
-- Use placement-time contract, discounted food subtotal, and full delivery fee.
-- Recognize only delivered, reconciled orders; keep cash separate from revenue.
WITH classified AS (
    SELECT
        r.*,
        CASE
            WHEN order_status IS NULL OR order_status NOT IN
                ('delivered','cancelled','placed','preparing','picked_up')
                THEN 'unknown_order_status'
            WHEN order_status <> 'delivered' THEN 'not_delivered'
            WHEN delivered_at IS NULL OR placed_at IS NULL
                OR delivered_at < placed_at THEN 'invalid_delivery_time'
            WHEN COALESCE(payment_reconciliation_status, 'unknown') <> 'match_within_cent'
                OR COALESCE(succeeded_payment_count, 0) <> 1 THEN 'payment_unresolved'
            WHEN COALESCE(contract_match_status, 'unknown') <> 'unique_candidate'
                OR commission_pct IS NULL OR commission_pct < 0 OR commission_pct > 100
                THEN 'contract_unresolved'
            WHEN COALESCE(item_reconciliation_status, 'unknown') <> 'match_within_cent'
                OR subtotal_amount IS NULL OR discount_amount IS NULL OR delivery_fee IS NULL
                OR total_amount IS NULL OR subtotal_amount < 0 OR discount_amount < 0
                OR discount_amount > subtotal_amount OR delivery_fee < 0
                OR ABS(total_amount - (subtotal_amount - discount_amount + delivery_fee)) > 0.01
                THEN 'amount_unresolved'
            ELSE 'eligible'
        END AS revenue_status
    FROM {{ ref('int_order_reconciliation') }} AS r
),
amounts AS (
    SELECT *,
        CASE WHEN revenue_status = 'eligible'
            THEN CAST(subtotal_amount - discount_amount AS DECIMAL(18,4))
        END AS commissionable_food_amount,
        CASE WHEN revenue_status = 'eligible'
            THEN CAST(ROUND((subtotal_amount - discount_amount) * commission_pct / 100.0, 2) AS DECIMAL(18,2))
            WHEN revenue_status = 'not_delivered' THEN CAST(0 AS DECIMAL(18,2))
        END AS commission_revenue,
        CASE WHEN revenue_status = 'eligible'
            THEN CAST(delivery_fee AS DECIMAL(18,4))
            WHEN revenue_status = 'not_delivered' THEN CAST(0 AS DECIMAL(18,4))
        END AS delivery_fee_revenue
    FROM classified
)
SELECT *,
    CAST(commission_revenue + delivery_fee_revenue AS DECIMAL(18,4)) AS platform_revenue,
    CASE WHEN revenue_status = 'eligible'
        THEN CAST(commissionable_food_amount - commission_revenue AS DECIMAL(18,4))
    END AS restaurant_food_proceeds
FROM amounts
