-- Profile candidate casts for Google Sheets strings without changing raw data.
-- Empty and space-only strings become NULL before TRY_CAST.
-- Numeric precision, units, and timezone/date conventions still require
-- confirmation: a successful cast alone does not prove business correctness.

WITH sheet_fields AS (
    SELECT 'courier_shifts_incentives' AS dataset, field_name, field_value
    FROM (SELECT shift_start_ts, shift_end_ts, base_hourly_rate, peak_bonus_per_order FROM raw_data.courier_shifts_incentives)
    UNPIVOT INCLUDE NULLS (field_value FOR field_name IN (shift_start_ts, shift_end_ts, base_hourly_rate, peak_bonus_per_order))
    UNION ALL
    SELECT 'marketing_campaigns_promos' AS dataset, field_name, field_value
    FROM (SELECT start_date, end_date, discount_value, min_order_subtotal FROM raw_data.marketing_campaigns_promos)
    UNPIVOT INCLUDE NULLS (field_value FOR field_name IN (start_date, end_date, discount_value, min_order_subtotal))
    UNION ALL
    SELECT 'restaurant_commission_contracts' AS dataset, field_name, field_value
    FROM (SELECT effective_from, effective_to, commission_pct, onboarding_fee FROM raw_data.restaurant_commission_contracts)
    UNPIVOT INCLUDE NULLS (field_value FOR field_name IN (effective_from, effective_to, commission_pct, onboarding_fee))
    UNION ALL
    SELECT 'support_refunds_disputes' AS dataset, field_name, field_value
    FROM (SELECT created_at, refund_amount FROM raw_data.support_refunds_disputes)
    UNPIVOT INCLUDE NULLS (field_value FOR field_name IN (created_at, refund_amount))
),

normalized AS (
    SELECT dataset, field_name, NULLIF(TRIM(field_value), '') AS raw_value,
           CASE
               WHEN field_name IN ('shift_start_ts', 'shift_end_ts', 'created_at') THEN 'TIMESTAMP'
               WHEN field_name IN ('base_hourly_rate', 'peak_bonus_per_order', 'discount_value', 'min_order_subtotal', 'commission_pct', 'onboarding_fee', 'refund_amount') THEN 'DECIMAL(18,4)'
               WHEN field_name IN ('start_date', 'end_date', 'effective_from', 'effective_to') THEN 'DATE'
           END AS candidate_type
    FROM sheet_fields
),

parsed AS (
    SELECT *,
           CASE WHEN candidate_type = 'DATE' THEN TRY_CAST(raw_value AS DATE) END AS parsed_date,
           CASE WHEN candidate_type = 'TIMESTAMP' THEN TRY_CAST(raw_value AS TIMESTAMP) END AS parsed_timestamp,
           CASE WHEN candidate_type = 'DECIMAL(18,4)' THEN TRY_CAST(raw_value AS DECIMAL(18,4)) END AS parsed_decimal
    FROM normalized
),

classified AS (
    SELECT *,
           CASE WHEN raw_value IS NOT NULL AND parsed_date IS NULL
                     AND parsed_timestamp IS NULL AND parsed_decimal IS NULL
                THEN 1 ELSE 0 END AS invalid_cast
    FROM parsed
)

SELECT dataset, field_name, candidate_type,
       COUNT(*) - COUNT(raw_value) AS missing,
       SUM(invalid_cast) AS invalid,
       COALESCE(CAST(MIN(parsed_date) AS VARCHAR(60)),
                CAST(MIN(parsed_timestamp) AS VARCHAR(60)),
                CAST(MIN(parsed_decimal) AS VARCHAR(60))) AS parsed_min,
       COALESCE(CAST(MAX(parsed_date) AS VARCHAR(60)),
                CAST(MAX(parsed_timestamp) AS VARCHAR(60)),
                CAST(MAX(parsed_decimal) AS VARCHAR(60))) AS parsed_max,
       MIN(CASE WHEN invalid_cast = 1 THEN LEFT(raw_value, 80) END) AS invalid_example
FROM classified
GROUP BY dataset, field_name, candidate_type
ORDER BY dataset, field_name;
