-- Read-only aggregate diagnostics. Schema follows the dev dbt profile.
SELECT 'order_count' AS metric, CAST(COUNT(*) AS DECIMAL(28,4)) AS metric_value
FROM dbt_dev_intermediate.int_order_profitability
UNION ALL
SELECT 'distinct_order_ids', CAST(COUNT(DISTINCT order_id) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_order_profitability
UNION ALL
SELECT 'revenue_status:' || revenue_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_order_profitability GROUP BY revenue_status
UNION ALL
SELECT 'order_cost_status:' || order_cost_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_order_profitability GROUP BY order_cost_status
UNION ALL
SELECT 'segment_cost_status:' || segment_cost_status, CAST(COUNT(*) AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_courier_order_cost_segments GROUP BY segment_cost_status
UNION ALL
SELECT 'known_platform_revenue', CAST(recognized_platform_revenue AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'matched_approved_refunds', CAST(matched_approved_refund_cost AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'unmatched_approved_refunds', CAST(unmatched_approved_refund_cost AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'known_scheduled_base_cost', CAST(known_scheduled_base_cost AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'allocated_base_cost', CAST(allocated_base_cost AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'unallocated_capacity_cost', CAST(unallocated_capacity_cost AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'unresolved_shift_count', CAST(unresolved_shift_count AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'overlap_flagged_shift_count', CAST(overlap_flagged_shift_count AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'candidate_peak_bonus_exposure', CAST(candidate_peak_bonus_exposure AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
UNION ALL
SELECT 'estimated_contribution_after_known_capacity_and_refunds',
       CAST(estimated_contribution_after_known_capacity_and_refunds AS DECIMAL(28,4))
FROM dbt_dev_intermediate.int_business_contribution_summary
ORDER BY metric;
