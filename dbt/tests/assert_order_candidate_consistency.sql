-- Check per-order grain and prevent ambiguous matches becoming definite IDs.
SELECT 'order_totals' AS check_name, o.order_id
FROM {{ ref('stg_orders') }} AS o
LEFT JOIN {{ ref('int_order_reconciliation') }} AS r ON o.order_id = r.order_id
WHERE r.order_id IS NULL
   OR r.total_amount <> o.total_amount
   OR r.subtotal_amount <> o.subtotal_amount
   OR r.discount_amount <> o.discount_amount
   OR r.delivery_fee <> o.delivery_fee

UNION ALL

SELECT 'contract_selection', order_id
FROM {{ ref('int_order_contract_match') }}
WHERE (contract_match_count = 1 AND (contract_id IS NULL OR commission_pct IS NULL))
   OR (contract_match_count <> 1 AND (contract_id IS NOT NULL OR commission_pct IS NOT NULL))

UNION ALL

SELECT 'promo_selection', order_id
FROM {{ ref('int_order_promo_match') }}
WHERE promo_context_match_count > promo_code_match_count
   OR (promo_context_match_count = 1 AND campaign_promo_id IS NULL)
   OR (promo_context_match_count <> 1 AND campaign_promo_id IS NOT NULL)
