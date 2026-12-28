SELECT
    NULLIF(TRIM(courier_id), '') AS courier_id,
    NULLIF(TRIM(city), '') AS city,
    LOWER(NULLIF(TRIM(vehicle_type), '')) AS vehicle_type,
    created_at
FROM {{ source('supabase', 'couriers') }}
