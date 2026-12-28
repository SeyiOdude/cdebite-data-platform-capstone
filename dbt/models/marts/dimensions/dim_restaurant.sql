-- Grain: restaurant_id. Current-state attributes, not a historical Type 2 dimension.
SELECT restaurant_id, restaurant_name, LOWER(city) AS restaurant_city_key,
    LOWER(cuisine_type) AS cuisine_key, is_active, avg_prep_time_mins,
    created_at, updated_at
FROM {{ ref('stg_restaurants') }}
