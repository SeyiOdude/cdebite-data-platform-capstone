# CDEBite intermediate marketing and funnel batch

Additive patch: previous staging and reconciliation packages remain unchanged.
No credentials or real source records. Six operations models and eight finance models
were validated on Redshift before preparing this batch.

## Model specifications

| Model | Grain | Purpose |
|---|---|---|
| int_order_promotion_attribution | order_id | Preserve recorded and linked event codes, contextual and price candidates, strict transaction-supported attribution |
| int_customer_order_history | order_id | Determine qualifying purchase and first observed vs repeat purchase |
| int_customer_campaign_participation | user_id + campaign_promo_id | First qualifying campaign use; observed repeat orders and maturity |
| int_campaign_retention | campaign_promo_id + cohort_date + customer_type | Campaign cohort outcomes and mature 30-day repeat rates |
| int_customer_sessions | user_id + session_id | Distinct customer sessions with observed elapsed duration |
| int_session_funnel | user_id + session_id | Ordered event stages and independently verified transaction link |
| int_session_funnel_summary | one snapshot row plus distinct date rows | Distinct sessions and customers, ordered funnel stage counts and conversions |

## Rules and scope

- Transactional promo code is retained exactly as staged; a transaction-supported
  attribution requires a positive discount, one unique contextual and amount-matching
  campaign, valid dates, restaurant city proxy, minimum subtotal, and no conflicting
  linked order_placed event code. Compare fixed/percentage discount to recorded amount
  within a cent. Other unmodelled stacking/caps/eligibility policies may explain mismatches.
- Linked order_placed event codes are matched on order_id AND user_id, not guessed
  from a session. Event-only evidence and no-code time/city/amount candidates remain
  visible but excluded from primary cohorts. A known code is not silently filled in.
- No code + zero discount is undiscounted only when the monetary record is valid.
  No code + positive discount remains a discount with unresolved or candidate attribution.
- Marketing purchase qualification uses delivered and one reconciled successful payment,
  independent of finance commission eligibility. First observed purchase is not necessarily
  lifetime-first. Signup in the available window is only supporting context; it is not proof
  of uniqueness across unknown identities. Customer identity uses stable user_id.
- A campaign participant is a distinct customer-campaign pair. First qualifying campaign
  purchase starts the 30-day observation window. Later qualifying purchases on any campaign
  count as retention behaviour. Same-time order ties do not prove a repeat purchase.
  Separate non-discounted, discounted and unknown discount repeat orders. A customer can
  return both with and without discounts. Campaign outcomes are descriptive, not lift or ROI.
- The last available order placement timestamp is a provisional observation cutoff; a
  follow-up window is mature only when index order time + 30 days <= cutoff. Current
  snapshot delivered status is used; historical as-of status is not available.
  Immature cohorts show observed repeat counts, but not full-window retention rates.
  A 31-day dataset will have limited mature cohorts. Do not fill empty rates with zero.
  Customer counts are distinct within each campaign/cohort; the same customer can appear
  across different campaigns. Never sum campaign customer counts as unique people.
- The exact observed event names in the profiling report are app_opened (15,495),
  restaurant_viewed (15,498), item_added (15,498), checkout_started (15,499), and
  order_placed (15,500), totaling 77,490 events. Source is likely transaction-linked and
  may underrepresent genuine abandoned sessions. Do not infer general app abandonment
  or true conversion rates for traffic not represented in the source.
- Sessions use composite user_id + session_id. Excluded identity-null events remain in
  staging and have a count in the diagnostic. Duplicate raw session IDs across users
  are distinct customer-session pairs. Session elapsed duration is first to last observed
  event time, not active engagement time. Mixed platforms/cities remain labelled.
- Strictly increasing event timestamps define each funnel stage. The earliest valid
  next stage is selected after the preceding stage. Do not order simultaneous events
  by arbitrary ID, infer missing steps or treat arrival time as event time. Repeated
  events and orphan order_placed events remain visible.
- Verified order event means a matching staged order ID and customer ID, not evidence
  of payment or delivery. The same order may be linked to more than one session; session
  conversion counts are not distinct order counts. Aggregate user counts are independently
  computed per daily scope and all-snapshot; daily distinct users are nonadditive.
- An observed stop is not a proven abandonment. Incomplete sequence and no later telemetry
  are separate statuses. Cross-session conversion and causal campaign lift require new
  data and research. No exposure or campaign spend denominator is invented.

## Install and verify

From repository root on the existing feature branch, preview archive, extract without overwriting:

```bash
git status -sb
unzip -l cdebite_intermediate_marketing.zip
unzip -n cdebite_intermediate_marketing.zip
uv run python checkers/check_marketing_fixture.py
```

The synthetic checker uses SQLite equivalents for date calculations and validates
business logic, including mature/incomplete cohorts, same session ID shared by
different users, temporal order, inferred promotions, and matching transaction
links. It is not a Redshift compilation test.

Keep the SSM tunnel and EC2 relay active. Run targeted models using one thread:

```bash
uv run python -m cdebite.warehouse.run_dbt run --select path:models/intermediate/marketing --threads 1
uv run python -m cdebite.warehouse.run_dbt test --select path:models/intermediate/marketing assert_marketing_grain_and_conservation assert_marketing_attribution_and_retention assert_marketing_funnel_rules --threads 1
uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_marketing_intermediate.sql --apply
```

Expected unchanged baseline: 15,500 order attribution/history rows, 77,490
staged app events; identity-valid event count must reconcile to customer-session
event counts. The actual campaign and funnel results are not predetermined.
If strict attribution is low or zero, investigate source codes/context/amounts rather
than relaxing rules to exaggerate campaign success. All 23 data tests in this batch
are expected to pass (20 generic tests + 3 singular tests).

If a model fails, inspect dbt run_results.json before selectively retrying. Stop at
the Redshift daily usage limit. Review and commit after passing warehouse tests.
Next: design marts/facts and dimensions; add incremental affected-key processing,
orchestration, operational controls and BI reporting.
