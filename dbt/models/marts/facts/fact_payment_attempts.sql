{{ config(materialized='incremental', incremental_strategy='merge', unique_key='payment_id', on_schema_change='fail') }}
-- Full candidate comparison is intentional: registered files do not expose row lineage.
-- Compare values by column name, not physical position; NULL transitions count as changes.
WITH candidate_rows AS (
-- Grain: one payment_id (attempt); retain failed and succeeded records individually.
-- Attempt amounts must not be summed as revenue; aggregate by currency and status.
-- Provider transaction reference is left in staging; no payment details published.
SELECT p.payment_id,p.order_id,o.user_id,o.restaurant_id,CAST(p.created_at AS DATE) AS payment_date,
    p.created_at,p.attempt_number,p.payment_method,p.payment_status,p.currency,p.amount AS attempt_amount,
    1 AS attempt_count,
    CASE WHEN p.payment_status='succeeded' THEN 1 ELSE 0 END AS succeeded_attempt_count,
    CASE WHEN p.payment_status='failed' THEN 1 ELSE 0 END AS failed_attempt_count,
    CASE WHEN p.payment_status='succeeded' THEN p.amount ELSE 0 END AS recorded_succeeded_amount
FROM {{ ref('stg_payments') }} p
LEFT JOIN {{ ref('fact_orders') }} o ON p.order_id=o.order_id
)
{% if is_incremental() %}
-- Read the existing target column definitions. A changed physical column order
-- must not change the meaning of a field comparison.
{% set target_columns = adapter.get_columns_in_relation(this) %}
{% if target_columns | length == 0 %}
    {{ exceptions.raise_compiler_error('Cannot inspect existing incremental relation columns') }}
{% endif %}
SELECT candidate_rows.*
FROM candidate_rows
LEFT JOIN {{ this }} AS previous_rows
    ON candidate_rows.payment_id = previous_rows.payment_id
WHERE previous_rows.payment_id IS NULL
{% for column in target_columns %}
    {% set col = adapter.quote(column.name) %}
    OR (
        candidate_rows.{{ col }} <> previous_rows.{{ col }}
        OR (candidate_rows.{{ col }} IS NULL AND previous_rows.{{ col }} IS NOT NULL)
        OR (candidate_rows.{{ col }} IS NOT NULL AND previous_rows.{{ col }} IS NULL)
    )
{% endfor %}
{% else %}
SELECT * FROM candidate_rows
{% endif %}
