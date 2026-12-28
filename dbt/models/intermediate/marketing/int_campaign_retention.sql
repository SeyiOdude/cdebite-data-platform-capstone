-- Grain: campaign_promo_id + cohort_date + customer_type.
-- A customer can participate in different campaigns; do not sum across campaigns as people.
-- Only customers with a full observation window enter the mature retention rates.
WITH cohort_totals AS (
    SELECT campaign_promo_id,cohort_date,customer_type,
        COUNT(*) AS distinct_participating_customers,
        COUNT(CASE WHEN has_full_30_day_window THEN 1 END) AS mature_customers,
        COUNT(CASE WHEN observed_repeat_customer THEN 1 END) AS observed_repeat_customers,
        COUNT(CASE WHEN observed_non_discounted_repeat_customer THEN 1 END) AS observed_non_discounted_repeat_customers,
        COUNT(CASE WHEN has_full_30_day_window AND observed_repeat_customer THEN 1 END) AS mature_repeat_customers,
        COUNT(CASE WHEN has_full_30_day_window AND observed_non_discounted_repeat_customer THEN 1 END)
          AS mature_non_discounted_repeat_customers,
        SUM(observed_repeat_order_count) AS observed_repeat_orders,
        SUM(discounted_repeat_order_count) AS discounted_repeat_orders,
        SUM(non_discounted_repeat_order_count) AS non_discounted_repeat_orders
    FROM {{ ref('int_customer_campaign_participation') }}
    GROUP BY campaign_promo_id,cohort_date,customer_type
)
SELECT *,
    distinct_participating_customers-mature_customers AS incomplete_window_customers,
    CAST(mature_repeat_customers * 1.0 / NULLIF(mature_customers,0) AS DECIMAL(18,6)) AS mature_30_day_repeat_rate,
    CAST(mature_non_discounted_repeat_customers * 1.0 / NULLIF(mature_customers,0) AS DECIMAL(18,6))
        AS mature_30_day_non_discounted_repeat_rate
FROM cohort_totals
