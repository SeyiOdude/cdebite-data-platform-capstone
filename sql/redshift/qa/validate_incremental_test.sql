-- Reconcile the synthetic rows after each phase.
SELECT COUNT(*) AS total_rows,
       COUNT(DISTINCT order_id) AS distinct_ids,
       SUM(amount) AS total_amount,
       COUNT(metadata) AS metadata_rows
FROM ${qa_schema}.orders;
