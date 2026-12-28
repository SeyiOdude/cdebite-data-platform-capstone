-- Grain: one staged order. Do not overwrite missing or unverified promo codes.
-- A campaign match is evidence-supported attribution, never proof of causal lift.
-- Restaurant city is a proxy; compare recorded discount with advertised amount.
WITH event_codes AS (
    SELECT o.order_id,
        COUNT(DISTINCT e.promo_code) AS linked_event_code_count,
        MIN(e.promo_code) AS linked_event_code
    FROM {{ ref('stg_orders') }} o
    LEFT JOIN {{ ref('stg_app_events') }} e
        ON o.order_id = e.order_id AND o.user_id = e.user_id
       AND e.event_name = 'order_placed' AND e.promo_code IS NOT NULL
    GROUP BY o.order_id
),
order_context AS (
    SELECT o.order_id, o.user_id, o.restaurant_id, o.placed_at, o.order_status,
        o.promo_code AS recorded_promo_code, o.subtotal_amount, o.discount_amount,
        LOWER(r.city) AS restaurant_city_key, e.linked_event_code_count,
        CASE WHEN e.linked_event_code_count = 1 THEN e.linked_event_code END AS linked_event_promo_code,
        CASE WHEN e.linked_event_code_count > 1 OR
            (o.promo_code IS NOT NULL AND e.linked_event_code_count = 1
                AND o.promo_code <> e.linked_event_code) THEN TRUE ELSE FALSE END AS code_evidence_conflict,
        CASE WHEN o.promo_code IS NOT NULL THEN o.promo_code
             WHEN e.linked_event_code_count = 1 THEN e.linked_event_code END AS evidence_promo_code
    FROM {{ ref('stg_orders') }} o
    LEFT JOIN {{ ref('stg_restaurants') }} r ON o.restaurant_id = r.restaurant_id
    JOIN event_codes e ON o.order_id = e.order_id
),
campaign_candidates AS (
    SELECT o.order_id, p.campaign_promo_id,
        CASE WHEN p.discount_type = 'fixed_amount'
                  AND p.discount_value BETWEEN 0 AND o.subtotal_amount
            THEN ROUND(p.discount_value, 2)
             WHEN p.discount_type = 'percentage' AND p.discount_value BETWEEN 0 AND 100
            THEN ROUND(o.subtotal_amount * p.discount_value / 100.0, 2)
        END AS advertised_discount_amount,
        o.discount_amount
    FROM order_context o
    JOIN {{ ref('stg_marketing_campaigns_promos') }} p
        ON CAST(o.placed_at AS DATE) BETWEEN p.start_date AND p.end_date
        AND o.restaurant_city_key = LOWER(p.target_city)
        AND o.subtotal_amount >= p.min_order_subtotal
        AND (o.evidence_promo_code IS NULL OR o.evidence_promo_code = p.promo_code)
    WHERE NOT o.code_evidence_conflict
),
candidate_counts AS (
    SELECT order_id,
        COUNT(campaign_promo_id) AS contextual_candidate_count,
        COUNT(CASE WHEN ABS(advertised_discount_amount - discount_amount) <= 0.01
            THEN campaign_promo_id END) AS amount_candidate_count,
        MAX(CASE WHEN ABS(advertised_discount_amount - discount_amount) <= 0.01
            THEN campaign_promo_id END) AS matching_campaign_id
    FROM campaign_candidates
    GROUP BY order_id
),
classified AS (
    SELECT o.*,
        COALESCE(c.contextual_candidate_count,0) AS contextual_candidate_count,
        COALESCE(c.amount_candidate_count,0) AS amount_candidate_count,
        CASE WHEN c.amount_candidate_count = 1 THEN c.matching_campaign_id END AS candidate_campaign_promo_id,
        CASE
            WHEN o.discount_amount IS NULL OR o.discount_amount < 0
                 OR o.subtotal_amount IS NULL OR o.subtotal_amount < o.discount_amount
                THEN 'invalid_or_unknown_amount'
            WHEN o.code_evidence_conflict THEN 'conflicting_recorded_codes'
            WHEN o.discount_amount = 0 AND o.evidence_promo_code IS NULL THEN 'no_code_no_discount'
            WHEN o.discount_amount = 0 THEN 'code_present_no_discount'
            WHEN o.evidence_promo_code IS NULL AND COALESCE(c.amount_candidate_count,0) = 1
                THEN 'missing_code_unique_candidate'
            WHEN o.evidence_promo_code IS NULL AND COALESCE(c.amount_candidate_count,0) > 1
                THEN 'missing_code_ambiguous_candidates'
            WHEN o.evidence_promo_code IS NULL THEN 'missing_code_no_amount_match'
            WHEN COALESCE(c.contextual_candidate_count,0) = 0 THEN 'code_no_context_match'
            WHEN COALESCE(c.amount_candidate_count,0) > 1 THEN 'code_ambiguous_amount_matches'
            WHEN COALESCE(c.amount_candidate_count,0) = 0 THEN 'code_amount_mismatch'
            WHEN o.recorded_promo_code IS NOT NULL THEN 'order_code_context_amount_match'
            ELSE 'event_code_context_amount_match'
        END AS attribution_status
    FROM order_context o LEFT JOIN candidate_counts c ON o.order_id = c.order_id
)
SELECT *,
    -- Primary cohort uses transactional code evidence only. Event-only/missing-code
    -- candidates remain visible but excluded from primary campaign outcomes.
    CASE WHEN attribution_status = 'order_code_context_amount_match'
        THEN candidate_campaign_promo_id END AS attributed_campaign_promo_id
FROM classified
