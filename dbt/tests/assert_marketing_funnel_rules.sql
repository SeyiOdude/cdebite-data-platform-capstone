WITH summary_check AS (
    SELECT COUNT(*) AS n,COUNT(DISTINCT user_id) AS customers
    FROM {{ ref('int_session_funnel') }}
)
SELECT 'invalid_stage_sequence' AS failed_check FROM {{ ref('int_session_funnel') }}
WHERE (viewed_at IS NOT NULL AND (opened_at IS NULL OR viewed_at<=opened_at))
   OR (added_at IS NOT NULL AND (viewed_at IS NULL OR added_at<=viewed_at))
   OR (checkout_at IS NOT NULL AND (added_at IS NULL OR checkout_at<=added_at))
   OR (order_event_at IS NOT NULL AND (checkout_at IS NULL OR order_event_at<=checkout_at))
   OR (verified_order_event_at IS NOT NULL AND (order_event_at IS NULL
       OR verified_order_event_at<order_event_at OR linked_transaction_order_count=0))
   OR observed_session_seconds<0
UNION ALL
SELECT 'non_monotonic_summary' FROM {{ ref('int_session_funnel_summary') }}
WHERE distinct_customer_sessions<opened_sessions OR opened_sessions<viewed_sessions
   OR viewed_sessions<item_sessions OR item_sessions<checkout_sessions
   OR checkout_sessions<ordered_event_sessions OR ordered_event_sessions<verified_order_sessions
   OR distinct_customers<opened_customers OR opened_customers<viewed_customers
   OR viewed_customers<item_customers OR item_customers<checkout_customers
   OR checkout_customers<ordered_event_customers OR ordered_event_customers<verified_order_customers
UNION ALL
SELECT 'snapshot_summary_count' FROM summary_check c
WHERE c.n>0 AND (SELECT COUNT(*) FROM {{ ref('int_session_funnel_summary') }}
    WHERE report_scope='all_snapshot' AND distinct_customer_sessions=c.n AND distinct_customers=c.customers)<>1
