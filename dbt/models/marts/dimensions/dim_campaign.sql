-- Grain: campaign_promo_id, not promo_code (a code may be reused).
SELECT campaign_promo_id,campaign_name,promo_code,LOWER(target_city) AS target_city_key,
    discount_type,discount_value,min_order_subtotal,start_date,end_date
FROM {{ ref('stg_marketing_campaigns_promos') }}
