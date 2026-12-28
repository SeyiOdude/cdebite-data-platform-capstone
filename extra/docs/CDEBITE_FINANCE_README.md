# CDEBite – intermediate finance implementation (batch 1)

This additive patch assumes the existing 12 staging models and six order-reconciliation
models have already been built. No existing file is overwritten; review the merge with
Git. No actual AWS credentials, state files, or data are included.

## Business rules and grains

| Model | Grain | Business purpose |
|---|---|---|
| int_order_revenue | order_id | Recognize platform commission and delivery fee for eligible delivered orders |
| int_courier_shift_costs | shift_id | Estimate scheduled base cost from shift duration × hourly rate |
| int_courier_order_cost_segments | courier_id + segment_start | Attribute short consecutive GPS intervals to their linked order and one unambiguous shift |
| int_courier_order_costs | order_id | Retain observed allocated and unresolved time for each order, including cancelled orders |
| int_courier_capacity_costs | shift_id | Separate observed allocation from residual capacity; flag overlapping shifts |
| int_order_profitability | order_id | Platform revenue less matched approved refunds and known observed base cost |
| int_unreconciled_refund_costs | ticket_id | Track unmatched approved refunds and pending exposure separately |
| int_business_contribution_summary | one available-snapshot row | Deduct total known scheduled base cost and all approved refunds exactly once |

### Policy and limitations

- Provisional revenue recognition uses delivered status, valid delivery timestamp, exactly
  one recorded succeeded payment matching the order total within one cent, item reconciliation,
  and one valid historical contract. Payment success is not proof of external bank settlement.
  Non-delivered orders recognize zero regular platform revenue; unresolved orders retain NULL.
  This conservative completion rule is an analytical working assumption, not a verified
  accounting or cancellation policy. Do not delete historical payment attempts.
- Restaurant-funded discount reduces the commissionable subtotal; commission is rounded to
  two decimal places. Delivery fee belongs to CDEBite. Restaurant funding is an assumption
  because funding is not explicit in the source. No promo code is not evidence of no discount.
- Approved platform-borne refunds are treated as analytical cost, pending refunds as exposure.
  All unmatched tickets are preserved. Refund creation timestamps are not payout timestamps.
- Orders and shifts/refunds are assumed comparable with the EUR payment amounts; the sheets
  lack currency codes. All amounts are analytical units until the currency basis is verified.
- Shift duration × hourly rate is a scheduled-cost estimate, not payroll. Consecutive GPS
  observations for the SAME order and courier within a default 300-second gap and order lifetime
  are allocated only if fully contained in a single valid, non-ambiguous intersecting shift.
  This threshold is a provisional quality guard; inspect coverage and sampling frequency.
  Longer gaps, terminal pings, cross-shift intervals, conflicting observations and absent
  telemetry are not filled in. Residual shift capacity is unallocated, not necessarily idle.
- Overlapping schedules are visible and are not automatically resolved. The scheduled-cost
  estimate includes all priced shift records; validate whether these represent genuine paid
  shifts. Estimated shifts with missing rates/dates are flagged. No courier cost is silently
  asserted to be zero just because telemetry was missing.
- Peak bonus eligibility is not currently specified. Candidate rate at delivered-order
  completion is retained if exactly one shift matches; do not deduct it as incurred bonus.
  The summary's candidate exposure is coverage-limited, not a cost or true upper bound.
  Confirm peak periods and payout evidence before finalizing bonus expense.
- Unknown/unreconciled revenue is NULL; aggregate known revenue is partial. Estimated
  contribution after known direct costs and the available-snapshot total are not certified
  net margin; payment processing fees, tax, fixed overhead, bonus actuals, and other unknown
  costs are excluded. The whole-snapshot summary uses the shift and order periods available:
  it is not a closed accounting period or a monthly report.
- Business-specific marts and incremental MERGE are deferred to the next phase. On the static
  capstone baseline, rebuild materialized intermediate tables while verifying calculations;
  downstream changes will later use separate processing checkpoints keyed by affected business IDs.

## Install and run

From the existing repository root and **on feat/dbt-transformations**:

1. Check git status; ensure staging + prior intermediate models exist. Preview the ZIP before
   extracting. Use the actual downloaded ZIP path.
   ```bash
   git status -sb
   unzip -l ~/Downloads/cdebite_intermediate_finance.zip
   unzip -n ~/Downloads/cdebite_intermediate_finance.zip -d .
   git status --short
   python checkers/check_finance_fixture.py
   ```
   The offline checker uses a tiny synthetic dataset with SQLite and a time-function shim.
   It checks arithmetic, grains, unknown vs zero, refund/capacity conservation, long GPS gaps
   and ambiguous shifts. It is not a Redshift integration test.

2. Start the existing EC2/SSM tunnel and verify your dbt connection. Keep the SSM terminal open.
   Verify the daily Redshift usage allowance instead of repeatedly running after the limit.
   Ensure intermediate models already exist and pass their tests.
   ```bash
   uv run python -m cdebite.warehouse.run_dbt debug
   uv run python -m cdebite.warehouse.run_dbt test --select path:models/intermediate --exclude path:models/intermediate/finance --threads 2
   ```
   If all 53 prior tests already pass, skip the second command; no need to rerun the baseline.
   The exclusion avoids finance model tests before they exist. Singular tests may need
   separate explicit selection if the local dbt selection configuration differs.

3. Run ONLY the new finance models and tests.
   ```bash
   uv run python -m cdebite.warehouse.run_dbt run --select path:models/intermediate/finance --threads 2
   uv run python -m cdebite.warehouse.run_dbt test --select path:models/intermediate/finance assert_finance_conservation assert_finance_revenue_rules assert_unique_courier_cost_segments --threads 2
   ```
   This intentionally does not use an ancestor selector or full refresh. Run and test results
   must succeed before publication. Preserve the full output and inspect diagnostic distributions.

4. Run the supplied SQL diagnostic using the existing scripted Data API runner.
   The project uses dbt_dev_intermediate by default; adjust the schema if your local target
   differs. Read the SQL before running.
   ```bash
   uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_finance_intermediate.sql --apply
   ```
   Expected invariant: order_profitability has 15,500 rows on the unchanged baseline;
   matched approved costs 9,006.11 and unmatched approved costs 4,586.35 in source units;
   approved total 13,592.46. Revenue/shift/GPS diagnostic results are not predetermined.
   Investigate low GPS coverage, invalid/overlap shifts or unrecognized revenue before calling
   the estimates final. Do not mark pending refunds as paid.

5. Review files, commit after a successful warehouse-run/test/diagnostic checkpoint, and
   proceed to delivery diagnostics, then marketing & funnel models. The intermediate schema
   will inherit the existing table materialization configuration.