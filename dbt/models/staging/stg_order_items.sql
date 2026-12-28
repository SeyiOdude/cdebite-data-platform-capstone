-- Deduplicate complete source business rows before standardizing values.
-- Do not choose a winner if source payloads differ for the same identifier.
WITH distinct_records AS (
    SELECT DISTINCT
        order_id,
        quantity,
        item_name,
        created_at,
        line_total,
        unit_price,
        item_category,
        order_item_id
    FROM {{ source('supabase', 'order_items') }}
)

SELECT
    NULLIF(TRIM(order_item_id), '') AS order_item_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    NULLIF(TRIM(item_name), '') AS item_name,
    NULLIF(TRIM(item_category), '') AS item_category,
    quantity,
    CAST(unit_price AS DECIMAL(18,4)) AS unit_price,
    CAST(line_total AS DECIMAL(18,4)) AS line_total,
    created_at
FROM distinct_records
