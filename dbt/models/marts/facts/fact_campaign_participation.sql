-- Grain: user_id + campaign_promo_id. First transaction-supported participation.
-- Censored cohorts retain counts but are excluded from mature retention denominator.
SELECT MD5(CAST(LENGTH(user_id) AS VARCHAR(16)) || ':' || user_id || ':' || campaign_promo_id) AS campaign_participation_key,
    user_id,campaign_promo_id,index_order_id,first_campaign_purchase_at,cohort_date,
    customer_type,observed_campaign_purchase_count,last_observed_order_at,followup_window_end,
    observed_repeat_order_count,discounted_repeat_order_count,non_discounted_repeat_order_count,
    unknown_discount_repeat_order_count,has_full_30_day_window,
    observed_repeat_customer,observed_non_discounted_repeat_customer
FROM {{ ref('int_customer_campaign_participation') }}
