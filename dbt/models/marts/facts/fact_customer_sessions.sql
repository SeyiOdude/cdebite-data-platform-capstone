{{ config(materialized='incremental', incremental_strategy='merge', unique_key='customer_session_key', on_schema_change='fail') }}
-- Full candidate comparison is intentional: registered files do not expose row lineage.
-- Compare values by column name, not physical position; NULL transitions count as changes.
WITH candidate_rows AS (
-- Grain: user_id + session_id. Hash a length-prefixed composite for BI; retain original keys.
-- Session conversion is not count of orders; one order can occur in multiple sessions.
SELECT MD5(CAST(LENGTH(user_id) AS VARCHAR(16)) || ':' || user_id || ':' || session_id) AS customer_session_key,
    user_id,session_id,session_date,
    CASE WHEN city_count=1 THEN LOWER(city_single) END AS session_city_key,
    platform_group,first_event_at,last_event_at,event_count,missing_timestamp_events,
    observed_session_seconds,opened_at,viewed_at,added_at,checkout_at,order_event_at,verified_order_event_at,
    linked_transaction_order_count,open_to_order_elapsed_seconds,funnel_status
FROM {{ ref('int_session_funnel') }}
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
    ON candidate_rows.customer_session_key = previous_rows.customer_session_key
WHERE previous_rows.customer_session_key IS NULL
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
