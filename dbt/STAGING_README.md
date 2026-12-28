# CDEBite staging

## Scope
Staging is source-aligned, one model per raw dataset, and materialized as views.
No raw records are updated or deleted. For the current target `dbt_dev`,
the configured custom schema is `dbt_dev_staging`.

Add the following to the root of `dbt/dbt_project.yml` (merge if a models
block already exists):

```yaml
models:
  cdebite:
    staging:
      +materialized: view
      +schema: staging
```

## Evidence and decisions (23 December 2026)

- Source row counts and identifiers were reconciled and all 17 source tests passed.
- Orders and application events have legitimate nullable milestone or optional reference columns.
  Preserve these as NULL, not artificial dates or unknown IDs.
- Four datasets contain identical complete business payloads; deduplicate before
  trimming/casting. Airbyte metadata remains in raw. Do not arbitrarily choose
  the latest record if a future identifier has conflicting business payloads.
- GPS: 832 repeated identifiers differ only in receipt timestamps, so aggregate
  first/latest reception and receipt count by the complete observation (including
  raw heading). Future differing observations sharing an ID fail the uniqueness test.
  Of the raw GPS rows, 11 headings are outside [0,360). Preserve raw heading and
  flag all out-of-range values. Exactly 360 is normalized to 0; other invalid
  headings become NULL in the clean heading field.
- Unknown promo codes: 1,995 orders and 3,990 app events. Support: 220 of 662
  tickets reference orders absent from this capstone extract. Keep all such
  rows and warn on the three relationship tests; don't invent matching records.
  Promo relationship coverage is code existence only, not campaign eligibility.
  Resolve or report unmatched values in intermediate/mart models.
- All 14 candidate Sheets date/time/numeric casts passed in the profile.
  Use TRY_CAST after blank-to-NULL. Required conversion columns have not-null tests.
  Keep commission_pct as percentage points; discount_value depends on discount_type.
- Cast transactional monetary amounts to DECIMAL(18,4) to align with reference
  rates and avoid binary floating-point arithmetic. This assumes four-place
  intermediate precision; reporting rounding and currency conversion are separate.
- Trim text and convert blanks to NULL; normalize observed enum values to lowercase
  except currency (uppercase); don't rewrite promo codes or IDs beyond trimming.
  Keep input timestamp values (no invented timezone conversion for Sheets).
- Do not copy users' names, emails, phones or couriers' names/phones into the
  analytical staging views. Raw retains them. Delivery coordinates and GPS
  positions remain necessary for delivery analysis; restrict view access as needed.
  Event properties remain as source text pending JSON-specific business requirements.
- Rules involving impossible ranges and chronological boundaries are hard tests.
  Sheet period ordering is an added logical check, not proven by the min/max profile.
  Monetary formulas were diagnostic with zero raw failures; do not establish
  accounting semantics before business validation.
- These are static capstone counts, not hard-coded runtime row count tests.
  The dbt reconciliation tests compare current source IDs and receipts dynamically.

## Static baseline

| Model | Expected rows |
|---|---:|
| stg_orders | 15,500 |
| stg_order_items | 38,754 |
| stg_payments | 17,327 |
| stg_users | 2,000 |
| stg_restaurants | 120 |
| stg_couriers | 150 |
| stg_courier_shifts_incentives | 3,472 |
| stg_marketing_campaigns_promos | 5 |
| stg_restaurant_commission_contracts | 240 |
| stg_support_refunds_disputes | 662 |
| stg_app_events | 77,490 |
| stg_driver_gps_pings | 79,241 |
| Total | 234,961 |

## Run

Keep the existing SSM tunnel running. From the repository root:

```bash
uv run python -m cdebite.warehouse.run_dbt run --select path:models/staging
uv run python -m cdebite.warehouse.run_dbt test --select path:models/staging
uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_staging_baseline.sql --apply
```

The three known incomplete relationships are expected warnings, not permissions
to ignore other failures. Investigate any new warnings or errors.
