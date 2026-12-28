# CDEBite dimensional data warehouse and analytical marts

Additive 22-model package over the validated 27 intermediate tables. Source files,
existing dbt project config and current models are untouched. The YAML model configs
materialize tables in the custom marts schema (normally dbt_dev_marts for the dev target).

## Conformed dimensions

| Dimension | Primary business key | Role |
|---|---|---|
| dim_customer | user_id | Current customer, contact PII omitted |
| dim_restaurant | restaurant_id | Current restaurant and cuisine |
| dim_courier | courier_id | Current courier metadata |
| dim_campaign | campaign_promo_id | Campaign promotion contract, not code alone |
| dim_restaurant_contract | contract_id | Historical effective-dated commission terms |
| dim_city | city_key | Normalized city, role-specific location |
| dim_delivery_stage | stage_name | Named lifecycle timing stages |
| dim_date | calendar_date (date_key also unique) | Continuous calendar across observed fact dates |

Use stable source business keys since these single-source dimensions have one
row per identity. No artificial Type 2 history is created for customer, restaurant
or courier; those are current-state views of source data. Contract IDs are already
business-effective version keys. Historical reporting links to resolved contract_id,
not the most recent contract. System-time corrections and full Type 2 snapshots
require additional future capture. Date and city are conformed role-playing dimensions:
not every city means the same business location. The date spine supports observed
fact dates, up to a 100,000-day safety bound; foreign-key tests catch truncation.
No fictitious product dimension is derived because the source has no stable product ID.

## Facts (grain before measures)

| Fact | Grain | Main dimensions and measures |
|---|---|---|
| fact_orders | order_id | customer, restaurant, courier, contract, attributed campaign, date, city; order amounts, payment counts, matched refunds, provisional revenue and contribution, delivery measures |
| fact_order_items | order_item_id | order lineage, customer, restaurant, date; quantity, line amount |
| fact_payment_attempts | payment_id | order lineage, customer, restaurant, payment date, method/status/currency; attempt and succeeded amount |
| fact_support_tickets | ticket_id | raw order reference, optional linked order, customer, restaurant, ticket date; approved and pending amounts |
| fact_courier_shifts | shift_id | courier, shift city, start/end date; scheduled and allocated time/cost |
| fact_delivery_stages | order_id + stage_name | order lineage, date, customer, restaurant, courier, stage; observed duration, benchmark deviation |
| fact_customer_sessions | user_id + session_id | customer, city, session date; event counts, strict funnel stages |
| fact_campaign_participation | user_id + campaign_promo_id | customer, campaign, first-use date; observed repeats and mature follow-up |
| fact_courier_city_hour | city_key + demand_hour | city and demand date; counts, scheduled hours and demand/supply indicator |

Composite grains have deterministic MD5 keys based on length-prefixed first
components and retained original keys. Hash uniqueness is tested. These keys simplify
BI relationships; they are not anonymization and do not establish a new business
entity. Order IDs on detail facts are degenerate lineage keys. For semantic models
use dimensions-to-facts one-to-many with single-direction filters; do not directly
join all facts or all child rows to each other. Order-level amounts are not published
on payment, item, ticket or stage facts. Fact-to-fact relationships in tests are
lineage assertions, not an instruction to enable bidirectional BI relationships.

Names/email/phone, exact location coordinates, provider references and support reason
text remain outside the general marts. Detailed telemetry remains in the staging layer;
a separate GPS/event fact can be added for restricted drilldown if required.

## Dashboard-ready tables and grain

- mart_finance_snapshot (one snapshot): sum known platform revenue, subtract all
  scheduled base cost and approved refunds (matched and unmatched) exactly once.
  Base cost already includes allocated and residual capacity. Do not subtract
  allocated cost a second time. Snapshot is partial analytical contribution, not
  audited/monthly net profit; currency/schedule basis and bonus eligibility unresolved.
- mart_order_daily (order placement date, restaurant city, cuisine): order counts,
  recorded order value, known revenue, observed direct cost/partial contribution,
  cancellation and measured delivery duration. Unmatched refunds and unallocated
  capacity are deliberately not forced to order dimensions.
- mart_delivery_stage_daily (date, city, cuisine, stage): measured/scored counts,
  historical P90 flags, durations. Divisor for anomaly rate is scored rows only,
  and no promised SLA is claimed. Do not add overall duration to overlapping stages.
- mart_campaign_retention (campaign, cohort date, customer type): mature 30-day
  rates exclude incomplete windows; one mature pair in baseline, so no reliable
  campaign comparison. Inferred promotions and unverified codes are excluded.
- mart_session_funnel (all snapshot plus session date): distinct session and customer
  counts and ordered stage conversion; source near-complete order-linked journeys
  underrepresent independent abandoned sessions. Daily distinct customers are not additive.

Facts contain additive numerators/denominators where valid; recompute ratios after
filters, do not average ratios across groups. Cross-currency payments must remain
grouped by currency. Distinct customers across days/campaigns and unique couriers across
hours are nonadditive. No unsupported causal/actual SLA/investment-style conclusion
should be drawn from this analysis.

## Implementation

Run from repository root on the reviewed feature branch. Preview the ZIP, extract
without overwriting, and keep your existing dbt profiles and dbt_project.yml intact.

```bash
git status -sb
unzip -l cdebite_dimensional_marts.zip
unzip -n cdebite_dimensional_marts.zip
uv run python checkers/check_dimensional_fixture.py
```

The local test fixture uses SQLite date/hash equivalents and synthetic sources.
It verifies grain, key shape, payment attempts, date spine, orphan refunds and
finance reconciliation. It is not warehouse integration testing.

With your current EC2/SSM tunnel and usage allowance, build in dependency order using
one thread. These are three targeted commands, not full project reruns.

```bash
uv run python -m cdebite.warehouse.run_dbt run --select path:models/marts/dimensions --threads 1
uv run python -m cdebite.warehouse.run_dbt run --select path:models/marts/facts --threads 1
uv run python -m cdebite.warehouse.run_dbt run --select path:models/marts/analytics --threads 1
```

Expected 8, 9 and 5 successful builds respectively. If the active user lacks schema-create
permission, use the normal approved DBT schema-access process; do not broaden access blindly.
If usage limit is reached, wait for next allocation or approved allowance. If a timeout
or SQL error occurs, inspect run_results.json and retry only failed or skipped dependencies.

```bash
uv run python -m cdebite.warehouse.run_dbt test --select path:models/marts assert_dimensional_grains assert_dimensional_mart_reconciliation assert_fact_amount_conservation --threads 1
uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_dimensional_marts.sql --apply
```

There are 75 generic YAML tests and 3 singular conservation tests in this batch;
test selection may include additional related tests depending on local configuration.
Validate before publishing or connecting BI. Expected unchanged baseline:
- Customers 2,000; restaurants 120; couriers 150; campaign promotion rows 5;
  historical contract rows 240.
- Orders 15,500; items 38,754; payment attempts 17,327; tickets 662 (220 unmatched);
  shifts 3,472; order-stage observations 62,000; campaign participation pairs 55;
  city-hour demand groups 2,936.
- Platform revenue 223,859.06; scheduled base cost 291,888.00; matched approved
  refunds 9,006.11; unmatched approved refunds 4,586.35; estimated contribution
  -81,621.40 in assumed common source monetary units. Exactly one mature campaign
  participation pair; 15,495 verified ordered sessions.
- Actual session count must reconcile to the validated intermediate; no fabricated
  count based solely on event counts.

Review Git diff and commit only intended models/docs/tests after successful warehouse
testing. Next: affected-key incremental processing, dependency-aware Airflow execution,
CI/quality gates, and BI semantic relationships. These packaged mart tables are full
rebuilds for the static capstone baseline, not yet production incremental marts.
