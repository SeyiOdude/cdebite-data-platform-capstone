-- A missing update timestamp cannot safely be ranked against a dated version.
-- Single missing timestamps and all-null ties remain subject to staging grain tests.
SELECT 'orders' AS dataset, order_id AS business_key
FROM {{ source('supabase','orders') }}
GROUP BY order_id HAVING COUNT(updated_at)>0 AND COUNT(updated_at)<COUNT(*)
UNION ALL
SELECT 'payments',payment_id FROM {{ source('supabase','payments') }}
GROUP BY payment_id HAVING COUNT(updated_at)>0 AND COUNT(updated_at)<COUNT(*)
UNION ALL
SELECT 'users',user_id FROM {{ source('supabase','users') }}
GROUP BY user_id HAVING COUNT(updated_at)>0 AND COUNT(updated_at)<COUNT(*)
UNION ALL
SELECT 'restaurants',restaurant_id FROM {{ source('supabase','restaurants') }}
GROUP BY restaurant_id HAVING COUNT(updated_at)>0 AND COUNT(updated_at)<COUNT(*)
