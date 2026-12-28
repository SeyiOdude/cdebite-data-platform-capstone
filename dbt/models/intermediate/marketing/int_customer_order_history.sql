-- Grain: one staged order including failed/cancelled/unqualified orders.
-- First observed qualifying purchase is NOT proven lifetime-first customer acquisition.
-- Purchase qualification uses delivered + one matching success; historical contract is
-- not an acquisition requirement. Sequence by placement then stable order_id.
WITH qualifying AS (
    SELECT r.order_id,r.user_id,r.placed_at,r.delivered_at,
        ROW_NUMBER() OVER (PARTITION BY r.user_id ORDER BY r.placed_at,r.order_id) AS purchase_sequence,
        MIN(r.placed_at) OVER (PARTITION BY r.user_id) AS first_observed_purchase_at
    FROM {{ ref('int_order_reconciliation') }} r
    WHERE r.user_id IS NOT NULL AND r.placed_at IS NOT NULL
        AND r.order_status = 'delivered' AND r.delivered_at >= r.placed_at
        AND r.payment_reconciliation_status = 'match_within_cent' AND r.succeeded_payment_count = 1
),
data_bounds AS (
    SELECT MIN(placed_at) AS first_observed_order_at, MAX(placed_at) AS last_observed_order_at
    FROM {{ ref('stg_orders') }}
)
SELECT r.order_id,r.user_id,r.placed_at,r.delivered_at,r.order_status,r.total_amount,r.discount_amount,
    r.payment_reconciliation_status,p.attribution_status,p.attributed_campaign_promo_id,
    u.signup_at,
    b.first_observed_order_at,b.last_observed_order_at,
    q.purchase_sequence,q.first_observed_purchase_at,
    CASE WHEN q.order_id IS NOT NULL THEN TRUE ELSE FALSE END AS is_qualifying_purchase,
    CASE WHEN q.purchase_sequence = 1 THEN 'first_observed_purchase'
         WHEN q.purchase_sequence > 1 THEN 'repeat_observed_purchase'
         ELSE 'not_qualifying_purchase' END AS purchase_status,
    CASE WHEN u.signup_at >= b.first_observed_order_at AND u.signup_at <= b.last_observed_order_at
        THEN TRUE ELSE FALSE END AS signup_in_observed_order_window
FROM {{ ref('int_order_reconciliation') }} r
LEFT JOIN qualifying q ON r.order_id = q.order_id
LEFT JOIN {{ ref('int_order_promotion_attribution') }} p ON r.order_id=p.order_id
LEFT JOIN {{ ref('stg_users') }} u ON r.user_id=u.user_id
CROSS JOIN data_bounds b
