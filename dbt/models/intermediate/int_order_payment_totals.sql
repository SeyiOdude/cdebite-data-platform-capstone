-- Grain: one row per order with payment attempts.
-- A succeeded attempt is a source status, not proof of bank settlement.
-- Do not sum monetary values across different or missing currencies.
SELECT
    order_id,
    COUNT(*) AS payment_attempt_count,
    COUNT(CASE WHEN payment_status = 'succeeded' THEN 1 END) AS succeeded_payment_count,
    COUNT(CASE WHEN payment_status = 'failed' THEN 1 END) AS failed_payment_count,
    COUNT(DISTINCT currency) AS payment_currency_count,
    CASE WHEN COUNT(DISTINCT currency) = 1 AND COUNT(currency) = COUNT(*)
         THEN MIN(currency) END AS payment_currency,
    CASE WHEN COUNT(DISTINCT currency) = 1 AND COUNT(currency) = COUNT(*)
         THEN CAST(SUM(CASE WHEN payment_status = 'succeeded' THEN amount ELSE 0 END)
                   AS DECIMAL(28,4)) END AS recorded_succeeded_amount,
    MIN(CASE WHEN payment_status = 'succeeded' THEN created_at END) AS first_succeeded_attempt_at,
    MAX(CASE WHEN payment_status = 'succeeded' THEN created_at END) AS last_succeeded_attempt_at
FROM {{ ref('stg_payments') }}
GROUP BY order_id
