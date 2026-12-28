-- Grain: courier_id. Current attributes; shift-specific attributes remain in shift fact.
SELECT courier_id, LOWER(city) AS courier_home_city_key, vehicle_type, created_at
FROM {{ ref('stg_couriers') }}
