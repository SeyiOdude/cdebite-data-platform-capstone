-- Grain: normalized city_key. Location roles differ (home, restaurant, shift, campaign).
WITH known_cities AS (
    SELECT LOWER(city) AS city_key FROM {{ ref('stg_users') }}
    UNION SELECT LOWER(city) FROM {{ ref('stg_restaurants') }}
    UNION SELECT LOWER(city) FROM {{ ref('stg_couriers') }}
    UNION SELECT LOWER(city) FROM {{ ref('stg_courier_shifts_incentives') }}
    UNION SELECT LOWER(target_city) FROM {{ ref('stg_marketing_campaigns_promos') }}
    UNION SELECT LOWER(city) FROM {{ ref('stg_app_events') }}
)
SELECT city_key FROM known_cities WHERE city_key IS NOT NULL
