{{ config(materialized='incremental', incremental_strategy='merge', unique_key='order_id', on_schema_change='fail') }}
-- Full candidate comparison is intentional: registered files do not expose row lineage.
-- Compare values by column name, not physical position; NULL transitions count as changes.
WITH candidate_rows AS (
-- Grain: one row per order. Join only validated one-row-per-order intermediates.
-- Transaction identifiers are degenerate keys. Amounts from different grains are
-- NEVER joined as children here. Revenue/margin are provisional analytical estimates.
SELECT p.order_id,p.user_id,p.restaurant_id,p.courier_id,p.contract_id,
    h.attributed_campaign_promo_id AS campaign_promo_id,t.city_key AS restaurant_city_key,
    t.cuisine_key,p.order_date,CAST(p.delivered_at AS DATE) AS delivered_date,
    CAST(p.cancelled_at AS DATE) AS cancelled_date,p.placed_at,p.delivered_at,p.cancelled_at,
    p.order_status,1 AS order_count,
    p.payment_currency,p.subtotal_amount,p.discount_amount,p.delivery_fee,p.total_amount,
    p.item_line_count,p.item_quantity,p.item_line_total,p.item_reconciliation_status,
    p.payment_attempt_count,p.succeeded_payment_count,p.failed_payment_count,
    p.recorded_succeeded_amount,p.payment_reconciliation_status,
    p.support_ticket_count,p.approved_refund_amount,p.pending_refund_amount,
    p.contract_match_status,p.commission_pct,p.revenue_status,p.commissionable_food_amount,
    p.commission_revenue,p.delivery_fee_revenue,p.restaurant_food_proceeds,p.platform_revenue,
    p.observed_courier_base_cost,p.order_cost_status,p.observed_order_seconds,p.allocated_seconds,
    p.candidate_peak_bonus_rate,p.contribution_before_courier_cost,
    p.contribution_after_known_direct_costs,p.contribution_basis,
    h.purchase_status,h.is_qualifying_purchase,h.purchase_sequence,
    h.attribution_status,t.chronology_valid,t.straight_line_distance_km,
    t.placed_to_preparing_seconds,t.preparing_to_pickup_seconds,t.pickup_to_delivery_seconds,
    t.placed_to_delivery_seconds,t.placed_to_cancellation_seconds,t.cancellation_last_observed_stage,
    t.promised_sla_status,t.preparation_collection_split_status,c.pickup_coverage_status
FROM {{ ref('int_order_profitability') }} p
LEFT JOIN {{ ref('int_delivery_timings') }} t ON p.order_id=t.order_id
LEFT JOIN {{ ref('int_customer_order_history') }} h ON p.order_id=h.order_id
LEFT JOIN {{ ref('int_order_shift_coverage') }} c ON p.order_id=c.order_id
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
    ON candidate_rows.order_id = previous_rows.order_id
WHERE previous_rows.order_id IS NULL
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
