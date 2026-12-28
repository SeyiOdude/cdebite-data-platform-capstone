# CDEBite intermediate operations — delivery performance and coverage

This additive pack builds on the 12 staged models, order reconciliation and the
successfully validated finance package. No existing file is replaced.
The milestone is **diagnostic delivery analytics**, not contractual SLA measurement.

## Model definitions

| Model | Grain | Purpose |
|---|---|---|
| int_delivery_timings | order_id | Validated lifecycle timing, straight-line distance proxy, cancellation last observed stage |
| int_delivery_stage_observations | order_id + stage_name | Four stage observations per order; retain NULL duration |
| int_delivery_benchmarks | scoring week + benchmark scope + dimensional group + stage_name | Historical P50 and P90, using prior completed deliveries |
| int_delivery_anomalies | order_id + stage_name | Select one adequately supported benchmark and flag variance |
| int_order_shift_coverage | order_id | Match courier schedules at observed milestones and retain GPS segment outcomes |
| int_courier_coverage_hourly | restaurant city + order-bearing hour | Compare demand to prorated scheduled supply without order/shift fan-out |

## Business rules and constraints

- Actual delivery duration uses placed_at and delivered_at, not the ETA.
- The supplied source has no original customer promise or meal-ready timestamp.
  Never label P90 deviations as broken customer SLAs or preparation-to-pickup as pure
  restaurant delay. Preparation-to-pickup combines both preparation and collection.
- For cancelled orders, classify the last recorded valid milestone before cancellation.
  Missing milestones are not proof they never happened. This is not the cancellation cause.
- Invalid chronology stays visible; duration estimates are withheld.
- Restaurant city proxies the request location. Straight-line restaurant-to-delivery
  distance uses valid coordinates and clamped spherical cosine; it is not road distance.
  Cuisine and city reflect available restaurant records, not historical dimension versions.
  Hour bands are 00–05, 06–11, 12–17, 18–23 using the stored clock. Confirm time zone
  before calling them local peak periods. Bands are provisional, not business peak policy.
- For every scoring week, training uses delivered orders whose delivery completion is
  within the previous 28 days and strictly before the scoring week. No same-week or
  future deliveries enter benchmark training. Since the capstone is static and has
  a short history, missing benchmarks are expected in its earliest weeks.
- Minimum sample count defaults to 20 per group. Preferred group: city + cuisine +
  distance band + time-of-day band. Fallback: city + hour band, then global hour band.
  Both thresholds can be tuned after examining coverage; never hide fallback.
- P50 is a historical median and P90 is the anomaly threshold. An anomaly is a potential
  bottleneck requiring investigation, not attribution of fault. Benchmark estimates
  do not predict the customer's promised time.
- Courier schedule intersection uses half-open [start,end) intervals. Shift intersections
  at placement/pickup/delivery are not actual assignment or attendance. Historical GPS
  segments reuse the finance model's conservative evidence. No schedule/no observation
  is a coverage gap, not proof of no courier activity.
- Hourly supply is the sum of portions of scheduled shifts overlapping an order-bearing
  city-hour. Demand is aggregated separately before the join. The hour model excludes
  missing city/time and zero-demand hours; report these separately for true full-day
  utilisation. Overlapping shift records are flagged and the rate is withheld.
- Real observed active time, queueing, route distance, payroll, congestion and restaurant
  ready-time data are required to isolate root cause. No causal claim is made.

## Runbook — from repository root

Preview files and unzip without overwrite. Adjust the archive path as required.

```bash
git status -sb
unzip -l cdebite_intermediate_delivery.zip
unzip -n cdebite_intermediate_delivery.zip
uv run python checkers/check_delivery_fixture.py
```

The checker uses synthetic rows and SQLite function equivalents, not a Redshift
integration test. The percentile and date functions use Redshift's documented forms:
https://docs.aws.amazon.com/redshift/latest/dg/r_PERCENTILE_CONT.html
https://docs.aws.amazon.com/redshift/latest/dg/r_DATE_TRUNC.html
https://docs.aws.amazon.com/redshift/latest/dg/r_DATEADD_function.html

Start or retain the existing SSM tunnel. Once connected, profile the date bounds
of orders, GPS events and schedules (data bounds are not proof of continuous coverage):

```bash
uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/profile_operational_date_coverage.sql --apply
```

Run only these six new models, using one thread after prior connection instability:

```bash
uv run python -m cdebite.warehouse.run_dbt run --select path:models/intermediate/operations --threads 1
uv run python -m cdebite.warehouse.run_dbt test --select path:models/intermediate/operations assert_delivery_model_conservation assert_delivery_benchmark_rules assert_delivery_stage_and_capacity_rules --threads 1
uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_delivery_intermediate.sql --apply
```

On the unchanged 15,500-order baseline, expect 15,500 timing rows and 62,000
stage and anomaly rows each (including unmeasurable observations). Other metrics
must be assessed from the warehouse; not predetermined. Missing benchmarks,
missing shift coverage or unmeasurable stages are diagnostic statuses, not tests
that must equal zero. If an error occurs, inspect run_results.json before retrying.
If the daily usage limit is reached, stop and resume later; do not raise it automatically.

After successful warehouse tests and review, commit the batch. The next domain is
customer retention, campaign attribution and funnel analysis.
