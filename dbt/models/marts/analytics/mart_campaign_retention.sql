-- Grain: campaign + first observed use cohort date + customer_type.
-- Counts and mature-window denominators, not causal ROI or verified lifetime acquisition.
WITH cohort_totals AS (
    SELECT campaign_promo_id,cohort_date,customer_type,
        COUNT(*) AS distinct_participating_customers,
        COUNT(CASE WHEN has_full_30_day_window THEN 1 END) AS mature_customers,
        COUNT(CASE WHEN observed_repeat_customer THEN 1 END) AS observed_repeat_customers,
        COUNT(CASE WHEN observed_non_discounted_repeat_customer THEN 1 END) AS observed_non_discounted_repeat_customers,
        COUNT(CASE WHEN has_full_30_day_window AND observed_repeat_customer THEN 1 END) AS mature_repeat_customers,
        COUNT(CASE WHEN has_full_30_day_window AND observed_non_discounted_repeat_customer THEN 1 END)
          AS mature_non_discounted_repeat_customers
    FROM {{ ref('fact_campaign_participation') }}
    GROUP BY campaign_promo_id,cohort_date,customer_type
)
SELECT c.*,p.campaign_name,
    c.distinct_participating_customers-c.mature_customers AS incomplete_window_customers,
    CAST(c.mature_repeat_customers*1.0/NULLIF(c.mature_customers,0) AS DECIMAL(18,6)) AS mature_30_day_repeat_rate,
    CAST(c.mature_non_discounted_repeat_customers*1.0/NULLIF(c.mature_customers,0) AS DECIMAL(18,6))
        AS mature_30_day_non_discounted_repeat_rate
FROM cohort_totals c LEFT JOIN {{ ref('dim_campaign') }} p ON c.campaign_promo_id=p.campaign_promo_id
