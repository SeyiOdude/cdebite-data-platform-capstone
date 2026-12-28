# CDEBite intermediate: order reconciliation

This phase is deliberately limited to the order domain. Further courier-shift,
GPS and marketing-funnel models will use their own appropriate grains.

## Schema and materialization

Add the intermediate configuration under the existing `models.cdebite` block:

```yaml
models:
  cdebite:
    staging:
      +materialized: view
      +schema: staging
    intermediate:
      +materialized: table
      +schema: intermediate
```

The development schema will be `dbt_dev_intermediate`. Tables materialize the
repeated aggregates and joins once per dbt run, unlike the staging views.
Rebuild them after upstream data changes.

## Design

- Aggregate items, payment attempts and support tickets BEFORE joining orders.
- Count orders without items or payment attempts and keep their records.
- Failed attempts do not count as recorded successful payments. Multiple
  successful attempts are summed, not arbitrarily reduced to one. Do not treat
  this as confirmed cash settlement. Amount comparisons are exploratory and
  only made for a single EUR payment currency, with a one-cent tolerance.
- Support tickets referencing absent orders are retained in the refund aggregate
  with has_matching_order=false. Only matching tickets enter the order-grain
  reconciliation. Approved and pending refund amounts stay separate. There is
  no proof of disbursement or explicit refund currency in the source.
- Contract candidates use restaurant and placement date (inclusive effective
  dates). Only a unique candidate exposes its contract ID and percentage points.
  No commission monetary calculation is made; confirm commission base first.
- Promo candidates use code, inclusive campaign date, restaurant city as a
  proxy for order city, and minimum order subtotal. These are exploratory
  context matches, not confirmed campaign eligibility or discount attribution.
  Unknown codes are retained; unmatched/ambiguous context is reported.
  No wildcard city or alternative geographical logic is assumed.
- Do not calculate order profitability without agreed commission basis,
  delivery/courier cost allocation, discount funding and refund policy.
- Delivery timing fields use timestamp differences in seconds when endpoints
  exist. No SLA or completed-order business filter is imposed here.

## Validation

Run from the repository root with the SSM tunnel active:

```bash
uv run python -m cdebite.warehouse.run_dbt run --select path:models/intermediate
uv run python -m cdebite.warehouse.run_dbt test --select path:models/intermediate
uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_order_intermediate.sql --apply
```

Expect 15,500 order rows and distinct order IDs (current capstone snapshot).
All 662 staged support tickets must be represented in the refund aggregate,
including the 220 tickets unmatched to orders; 442 matched tickets appear in
the order reconciliation. The reported successful amount and order value may
differ; these are diagnoses, not hard-failing data tests.
