-- Grain: user_id + attributed_campaign_promo_id, first qualifying use per pair.
-- Later qualifying purchases (any campaign) within 30 days are repeat behaviour.
-- A same-timestamp order cannot establish that a later purchase was made.
-- Last observed order timestamp is a provisional observation cutoff, not evidence of completeness.
WITH campaign_purchases AS (
    SELECT h.*,
        ROW_NUMBER() OVER (
            PARTITION BY user_id,attributed_campaign_promo_id ORDER BY placed_at,order_id
        ) AS campaign_purchase_sequence,
        COUNT(*) OVER (PARTITION BY user_id,attributed_campaign_promo_id) AS observed_campaign_purchase_count
    FROM {{ ref('int_customer_order_history') }} h
    WHERE is_qualifying_purchase AND attributed_campaign_promo_id IS NOT NULL
),
participants AS (
    SELECT user_id,attributed_campaign_promo_id AS campaign_promo_id,
        order_id AS index_order_id,placed_at AS first_campaign_purchase_at,
        CAST(placed_at AS DATE) AS cohort_date,observed_campaign_purchase_count,
        CASE WHEN purchase_sequence=1 THEN 'first_observed_purchase'
             ELSE 'existing_observed_customer' END AS customer_type,
        last_observed_order_at,
        DATEADD(day,30,placed_at) AS followup_window_end
    FROM campaign_purchases
    WHERE campaign_purchase_sequence=1
),
repeat_orders AS (
    SELECT p.user_id,p.campaign_promo_id,
        COUNT(h.order_id) AS observed_repeat_order_count,
        COUNT(CASE WHEN h.discount_amount>0 THEN h.order_id END) AS discounted_repeat_order_count,
        COUNT(CASE WHEN h.discount_amount=0 THEN h.order_id END) AS non_discounted_repeat_order_count,
        COUNT(CASE WHEN h.order_id IS NOT NULL AND (h.discount_amount IS NULL OR h.discount_amount<0)
            THEN h.order_id END) AS unknown_discount_repeat_order_count
    FROM participants p
    LEFT JOIN {{ ref('int_customer_order_history') }} h
      ON p.user_id=h.user_id AND h.is_qualifying_purchase
      AND h.placed_at > p.first_campaign_purchase_at
      AND h.placed_at <= p.followup_window_end
    GROUP BY p.user_id,p.campaign_promo_id
)
SELECT p.*, r.observed_repeat_order_count,r.discounted_repeat_order_count,
    r.non_discounted_repeat_order_count,r.unknown_discount_repeat_order_count,
    CASE WHEN p.last_observed_order_at >= p.followup_window_end THEN TRUE ELSE FALSE END AS has_full_30_day_window,
    CASE WHEN r.observed_repeat_order_count>0 THEN TRUE ELSE FALSE END AS observed_repeat_customer,
    CASE WHEN r.non_discounted_repeat_order_count>0 THEN TRUE ELSE FALSE END AS observed_non_discounted_repeat_customer
FROM participants p
JOIN repeat_orders r ON p.user_id=r.user_id AND p.campaign_promo_id=r.campaign_promo_id
