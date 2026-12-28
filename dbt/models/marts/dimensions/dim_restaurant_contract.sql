-- Grain: contract_id. Source-provided effective-dated history.
-- Orders link to the already resolved valid contract_id, not latest restaurant terms.
-- This contains business-effective history, not system-time revision/audit history.
SELECT contract_id,restaurant_id,effective_from,effective_to,commission_pct,onboarding_fee
FROM {{ ref('stg_restaurant_commission_contracts') }}
