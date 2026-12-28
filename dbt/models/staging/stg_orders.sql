-- Version-aware staging. Business version timestamp is distinct from ingestion time.
WITH normalized_versions AS (
SELECT DISTINCT
    NULLIF(TRIM(order_id), '') AS order_id,
    NULLIF(TRIM(user_id), '') AS user_id,
    NULLIF(TRIM(restaurant_id), '') AS restaurant_id,
    NULLIF(TRIM(courier_id), '') AS courier_id,
    NULLIF(TRIM(promo_code), '') AS promo_code,
    LOWER(NULLIF(TRIM(order_status), '')) AS order_status,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    updated_at,
    CAST(subtotal_amount AS DECIMAL(18,4)) AS subtotal_amount,
    CAST(discount_amount AS DECIMAL(18,4)) AS discount_amount,
    CAST(delivery_fee AS DECIMAL(18,4)) AS delivery_fee,
    CAST(total_amount AS DECIMAL(18,4)) AS total_amount,
    delivery_latitude,
    delivery_longitude
FROM {{ source('supabase', 'orders') }}
),
ranked_versions AS (
    SELECT *, DENSE_RANK() OVER (PARTITION BY order_id ORDER BY updated_at DESC NULLS LAST) AS version_rank
    FROM normalized_versions
)
SELECT
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    promo_code,
    order_status,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    updated_at,
    subtotal_amount,
    discount_amount,
    delivery_fee,
    total_amount,
    delivery_latitude,
    delivery_longitude
FROM ranked_versions
WHERE version_rank=1
