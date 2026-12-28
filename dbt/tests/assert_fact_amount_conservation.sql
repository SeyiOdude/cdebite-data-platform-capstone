-- Keep order, item, payment, ticket and shift amounts at their own independent grains.
WITH stage_orders AS (SELECT SUM(total_amount) AS amount FROM {{ ref('stg_orders') }}),
fact_order_amount AS (SELECT SUM(total_amount) AS amount FROM {{ ref('fact_orders') }}),
stage_items AS (SELECT SUM(line_total) AS amount FROM {{ ref('stg_order_items') }}),
fact_item_amount AS (SELECT SUM(line_total) AS amount FROM {{ ref('fact_order_items') }}),
stage_pay AS (
    SELECT currency,payment_status,COUNT(*) AS n,SUM(amount) AS amount
    FROM {{ ref('stg_payments') }} GROUP BY currency,payment_status
),
fact_pay AS (
    SELECT currency,payment_status,COUNT(*) AS n,SUM(attempt_amount) AS amount
    FROM {{ ref('fact_payment_attempts') }} GROUP BY currency,payment_status
),
stage_refunds AS (
    SELECT COALESCE(SUM(CASE WHEN status='approved' THEN refund_amount ELSE 0 END),0) AS amount
    FROM {{ ref('stg_support_refunds_disputes') }}
),
fact_refunds AS (SELECT COALESCE(SUM(approved_refund_cost),0) AS amount FROM {{ ref('fact_support_tickets') }})
SELECT 'order_amount' AS failed_check FROM stage_orders s CROSS JOIN fact_order_amount f WHERE ABS(s.amount-f.amount)>0.01
UNION ALL SELECT 'item_amount' FROM stage_items s CROSS JOIN fact_item_amount f WHERE ABS(s.amount-f.amount)>0.01
UNION ALL
SELECT 'payment_status_currency_total' FROM stage_pay s FULL OUTER JOIN fact_pay f
    ON COALESCE(s.currency,'(null)')=COALESCE(f.currency,'(null)') AND COALESCE(s.payment_status,'(null)')=COALESCE(f.payment_status,'(null)')
WHERE s.n IS NULL OR f.n IS NULL OR s.n<>f.n OR ABS(s.amount-f.amount)>0.01
UNION ALL SELECT 'approved_refund_amount' FROM stage_refunds s CROSS JOIN fact_refunds f WHERE ABS(s.amount-f.amount)>0.01
