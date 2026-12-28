-- Grain: one row per order.
-- Candidate contract applicability: restaurant and order placement date,
-- inclusive of both contract dates. This convention must be confirmed
-- before calculating recognized commission. Never pick an arbitrary winner.
WITH matches AS (
    SELECT
        o.order_id,
        COUNT(c.contract_id) AS contract_match_count,
        CASE WHEN COUNT(c.contract_id) = 1 THEN MAX(c.contract_id) END AS contract_id,
        CASE WHEN COUNT(c.contract_id) = 1 THEN MAX(c.commission_pct) END AS commission_pct
    FROM {{ ref('stg_orders') }} AS o
    LEFT JOIN {{ ref('stg_restaurant_commission_contracts') }} AS c
        ON o.restaurant_id = c.restaurant_id
       AND CAST(o.placed_at AS DATE) BETWEEN c.effective_from AND c.effective_to
    GROUP BY o.order_id
)

SELECT
    order_id,
    contract_match_count,
    contract_id,
    commission_pct,
    CASE
        WHEN contract_match_count = 0 THEN 'no_contract'
        WHEN contract_match_count = 1 THEN 'unique_candidate'
        ELSE 'ambiguous_contract'
    END AS contract_match_status
FROM matches
