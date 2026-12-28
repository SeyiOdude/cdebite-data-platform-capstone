-- Grain: one row per order.
-- Candidate promotion context: code, inclusive placement date, restaurant
-- city as a proxy for order city, and minimum order subtotal. These assumptions
-- are not confirmed eligibility rules. Preserve codes without matches.
WITH candidates AS (
    SELECT
        o.order_id,
        o.promo_code,
        p.campaign_promo_id,
        p.discount_type,
        p.discount_value,
        CASE
            WHEN p.campaign_promo_id IS NOT NULL
             AND CAST(o.placed_at AS DATE) BETWEEN p.start_date AND p.end_date
             AND LOWER(r.city) = LOWER(p.target_city)
             AND o.subtotal_amount >= p.min_order_subtotal
            THEN 1 ELSE 0
        END AS context_matches
    FROM {{ ref('stg_orders') }} AS o
    LEFT JOIN {{ ref('stg_restaurants') }} AS r ON o.restaurant_id = r.restaurant_id
    LEFT JOIN {{ ref('stg_marketing_campaigns_promos') }} AS p ON o.promo_code = p.promo_code
),

matches AS (
    SELECT
        order_id,
        promo_code,
        COUNT(campaign_promo_id) AS promo_code_match_count,
        SUM(context_matches) AS promo_context_match_count,
        CASE WHEN SUM(context_matches) = 1
             THEN MAX(CASE WHEN context_matches = 1 THEN campaign_promo_id END)
        END AS campaign_promo_id,
        CASE WHEN SUM(context_matches) = 1
             THEN MAX(CASE WHEN context_matches = 1 THEN discount_type END)
        END AS candidate_discount_type,
        CASE WHEN SUM(context_matches) = 1
             THEN MAX(CASE WHEN context_matches = 1 THEN discount_value END)
        END AS candidate_discount_value
    FROM candidates
    GROUP BY order_id, promo_code
)

SELECT
    order_id,
    promo_code,
    promo_code_match_count,
    promo_context_match_count,
    campaign_promo_id,
    candidate_discount_type,
    candidate_discount_value,
    CASE
        WHEN promo_code IS NULL THEN 'no_promo'
        WHEN promo_code_match_count = 0 THEN 'unknown_code'
        WHEN promo_context_match_count = 0 THEN 'no_context_match'
        WHEN promo_context_match_count = 1 THEN 'unique_candidate'
        ELSE 'ambiguous_context'
    END AS promo_match_status
FROM matches
