-- Grain: user_id. Current-state (Type 1) customer attributes.
-- PII deliberately excluded; historic customer attributes are not reconstructed.
SELECT user_id, LOWER(city) AS home_city_key, account_status, signup_at
FROM {{ ref('stg_users') }}
