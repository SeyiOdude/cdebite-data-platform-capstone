-- Reconcile aggregate observations back to the source-aligned staging views.
-- Money is compared at its staged fixed-point precision, not formatted display values.
WITH checks AS (
    SELECT 'order_count' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COUNT(*) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'order_total_amount' AS metric,
           (SELECT COALESCE(SUM(total_amount), 0) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COALESCE(SUM(total_amount), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'order_subtotal' AS metric,
           (SELECT COALESCE(SUM(subtotal_amount), 0) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COALESCE(SUM(subtotal_amount), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'order_discount' AS metric,
           (SELECT COALESCE(SUM(discount_amount), 0) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COALESCE(SUM(discount_amount), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'order_delivery_fee' AS metric,
           (SELECT COALESCE(SUM(delivery_fee), 0) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COALESCE(SUM(delivery_fee), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'contract_context_count' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COUNT(*) FROM {{ ref('int_order_contract_match') }}) AS actual_value
    UNION ALL
    SELECT 'promo_context_count' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_orders') }}) AS expected_value,
           (SELECT COUNT(*) FROM {{ ref('int_order_promo_match') }}) AS actual_value
    UNION ALL
    SELECT 'item_aggregate_count' AS metric,
           (SELECT COUNT(DISTINCT order_id) FROM {{ ref('stg_order_items') }}) AS expected_value,
           (SELECT COUNT(*) FROM {{ ref('int_order_item_totals') }}) AS actual_value
    UNION ALL
    SELECT 'item_lines_preserved' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_order_items') }}) AS expected_value,
           (SELECT COALESCE(SUM(item_line_count), 0) FROM {{ ref('int_order_item_totals') }}) AS actual_value
    UNION ALL
    SELECT 'item_quantity_preserved' AS metric,
           (SELECT COALESCE(SUM(quantity), 0) FROM {{ ref('stg_order_items') }}) AS expected_value,
           (SELECT COALESCE(SUM(item_quantity), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'item_amount_preserved' AS metric,
           (SELECT COALESCE(SUM(line_total), 0) FROM {{ ref('stg_order_items') }}) AS expected_value,
           (SELECT COALESCE(SUM(item_line_total), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'order_item_lines' AS metric,
           (SELECT COALESCE(SUM(item_line_count), 0) FROM {{ ref('int_order_item_totals') }}) AS expected_value,
           (SELECT COALESCE(SUM(item_line_count), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'payment_aggregate_count' AS metric,
           (SELECT COUNT(DISTINCT order_id) FROM {{ ref('stg_payments') }}) AS expected_value,
           (SELECT COUNT(*) FROM {{ ref('int_order_payment_totals') }}) AS actual_value
    UNION ALL
    SELECT 'attempts_preserved' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_payments') }}) AS expected_value,
           (SELECT COALESCE(SUM(payment_attempt_count), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'successful_attempts_preserved' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_payments') }} WHERE payment_status = 'succeeded') AS expected_value,
           (SELECT COALESCE(SUM(succeeded_payment_count), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'failed_attempts_preserved' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_payments') }} WHERE payment_status = 'failed') AS expected_value,
           (SELECT COALESCE(SUM(failed_payment_count), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'succeeded_amount_preserved' AS metric,
           (SELECT COALESCE(SUM(amount), 0) FROM {{ ref('stg_payments') }} WHERE payment_status = 'succeeded') AS expected_value,
           (SELECT COALESCE(SUM(recorded_succeeded_amount), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'support_order_aggregate_count' AS metric,
           (SELECT COUNT(DISTINCT order_id) FROM {{ ref('stg_support_refunds_disputes') }}) AS expected_value,
           (SELECT COUNT(*) FROM {{ ref('int_order_refund_totals') }}) AS actual_value
    UNION ALL
    SELECT 'all_tickets_preserved' AS metric,
           (SELECT COUNT(*) FROM {{ ref('stg_support_refunds_disputes') }}) AS expected_value,
           (SELECT COALESCE(SUM(support_ticket_count), 0) FROM {{ ref('int_order_refund_totals') }}) AS actual_value
    UNION ALL
    SELECT 'all_approved_amount_preserved' AS metric,
           (SELECT COALESCE(SUM(refund_amount), 0) FROM {{ ref('stg_support_refunds_disputes') }} WHERE status = 'approved') AS expected_value,
           (SELECT COALESCE(SUM(approved_refund_amount), 0) FROM {{ ref('int_order_refund_totals') }}) AS actual_value
    UNION ALL
    SELECT 'all_pending_amount_preserved' AS metric,
           (SELECT COALESCE(SUM(refund_amount), 0) FROM {{ ref('stg_support_refunds_disputes') }} WHERE status = 'pending') AS expected_value,
           (SELECT COALESCE(SUM(pending_refund_amount), 0) FROM {{ ref('int_order_refund_totals') }}) AS actual_value
    UNION ALL
    SELECT 'matched_tickets_preserved' AS metric,
           (SELECT COALESCE(SUM(support_ticket_count), 0) FROM {{ ref('int_order_refund_totals') }} WHERE has_matching_order) AS expected_value,
           (SELECT COALESCE(SUM(support_ticket_count), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'matched_approved_amount_preserved' AS metric,
           (SELECT COALESCE(SUM(approved_refund_amount), 0) FROM {{ ref('int_order_refund_totals') }} WHERE has_matching_order) AS expected_value,
           (SELECT COALESCE(SUM(approved_refund_amount), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
    UNION ALL
    SELECT 'matched_pending_amount_preserved' AS metric,
           (SELECT COALESCE(SUM(pending_refund_amount), 0) FROM {{ ref('int_order_refund_totals') }} WHERE has_matching_order) AS expected_value,
           (SELECT COALESCE(SUM(pending_refund_amount), 0) FROM {{ ref('int_order_reconciliation') }}) AS actual_value
)
SELECT metric, expected_value, actual_value
FROM checks
WHERE expected_value <> actual_value
   OR expected_value IS NULL
   OR actual_value IS NULL
