-- Diagnostic report for this development schema: grain, coverage and status splits.
-- Refund values are source-reported, not confirmed cash disbursements.
SELECT 'grain' AS section, 'staged_orders' AS metric, CAST(COUNT(*) AS DECIMAL(28,4)) AS value FROM dbt_dev_staging.stg_orders
UNION ALL SELECT 'grain', 'integrated_orders', COUNT(*) FROM dbt_dev_intermediate.int_order_reconciliation
UNION ALL SELECT 'grain', 'distinct_integrated_orders', COUNT(DISTINCT order_id) FROM dbt_dev_intermediate.int_order_reconciliation
UNION ALL SELECT 'amounts', 'staged_order_total', COALESCE(SUM(total_amount), 0) FROM dbt_dev_staging.stg_orders
UNION ALL SELECT 'amounts', 'integrated_order_total', COALESCE(SUM(total_amount), 0) FROM dbt_dev_intermediate.int_order_reconciliation
UNION ALL SELECT 'amounts', 'recorded_succeeded_amount', COALESCE(SUM(recorded_succeeded_amount), 0) FROM dbt_dev_intermediate.int_order_reconciliation
UNION ALL SELECT 'tickets', 'matched_tickets', COALESCE(SUM(support_ticket_count), 0) FROM dbt_dev_intermediate.int_order_refund_totals WHERE has_matching_order
UNION ALL SELECT 'tickets', 'unmatched_tickets', COALESCE(SUM(support_ticket_count), 0) FROM dbt_dev_intermediate.int_order_refund_totals WHERE NOT has_matching_order
UNION ALL SELECT 'amounts', 'matched_approved_refunds', COALESCE(SUM(approved_refund_amount), 0) FROM dbt_dev_intermediate.int_order_refund_totals WHERE has_matching_order
UNION ALL SELECT 'amounts', 'unmatched_approved_refunds', COALESCE(SUM(approved_refund_amount), 0) FROM dbt_dev_intermediate.int_order_refund_totals WHERE NOT has_matching_order
UNION ALL SELECT 'payment_reconciliation', payment_reconciliation_status, COUNT(*) FROM dbt_dev_intermediate.int_order_reconciliation GROUP BY payment_reconciliation_status
UNION ALL SELECT 'item_reconciliation', item_reconciliation_status, COUNT(*) FROM dbt_dev_intermediate.int_order_reconciliation GROUP BY item_reconciliation_status
UNION ALL SELECT 'contract_match', contract_match_status, COUNT(*) FROM dbt_dev_intermediate.int_order_reconciliation GROUP BY contract_match_status
UNION ALL SELECT 'promo_match', promo_match_status, COUNT(*) FROM dbt_dev_intermediate.int_order_reconciliation GROUP BY promo_match_status
ORDER BY section, metric;
