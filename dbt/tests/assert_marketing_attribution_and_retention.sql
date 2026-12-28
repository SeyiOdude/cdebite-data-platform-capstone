SELECT 'invalid_attribution' AS failed_check FROM {{ ref('int_order_promotion_attribution') }}
WHERE (attributed_campaign_promo_id IS NOT NULL AND
       (attribution_status <> 'order_code_context_amount_match' OR recorded_promo_code IS NULL
        OR discount_amount <= 0 OR amount_candidate_count <> 1 OR code_evidence_conflict))
   OR (attribution_status='order_code_context_amount_match' AND attributed_campaign_promo_id IS NULL)
   OR (attribution_status='no_code_no_discount' AND (recorded_promo_code IS NOT NULL OR discount_amount<>0))
UNION ALL
SELECT 'invalid_purchase_status' FROM {{ ref('int_customer_order_history') }}
WHERE (is_qualifying_purchase AND (purchase_sequence IS NULL OR order_status<>'delivered'
       OR COALESCE(payment_reconciliation_status,'unknown')<>'match_within_cent'))
   OR (NOT is_qualifying_purchase AND purchase_sequence IS NOT NULL)
UNION ALL
SELECT 'first_purchase_count' FROM {{ ref('int_customer_order_history') }}
WHERE is_qualifying_purchase GROUP BY user_id
HAVING COUNT(CASE WHEN purchase_sequence=1 THEN 1 END)<>1 OR COUNT(*)<>COUNT(DISTINCT purchase_sequence)
UNION ALL
SELECT 'repeat_count_conservation' FROM {{ ref('int_customer_campaign_participation') }}
WHERE observed_repeat_order_count<>discounted_repeat_order_count+non_discounted_repeat_order_count+unknown_discount_repeat_order_count
   OR (has_full_30_day_window AND last_observed_order_at<followup_window_end)
   OR (NOT has_full_30_day_window AND last_observed_order_at>=followup_window_end)
UNION ALL
SELECT 'invalid_mature_retention' FROM {{ ref('int_campaign_retention') }}
WHERE mature_customers>distinct_participating_customers
   OR mature_repeat_customers>mature_customers
   OR mature_non_discounted_repeat_customers>mature_repeat_customers
   OR (mature_customers=0 AND mature_30_day_repeat_rate IS NOT NULL)
   OR (mature_customers>0 AND mature_30_day_repeat_rate IS NULL)
   OR mature_30_day_repeat_rate<0 OR mature_30_day_repeat_rate>1
   OR mature_30_day_non_discounted_repeat_rate>mature_30_day_repeat_rate
