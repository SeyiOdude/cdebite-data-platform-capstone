# Data profiling, business KPI validation and interpretation

## Evidence hierarchy

I used source and Parquet counts to establish a physical landing baseline, Redshift reconciliation queries to compare raw and clean records, dbt model tests to validate conservation and grain, and deliberately small synthetic fixtures to verify exact arithmetic and boundary cases. The static baseline below was recorded during the original capstone implementation. The synthetic fixture numbers are examples, not actual CDEBite business performance. The public repo contains the queries and fixture code, not the original customer data or private logs.

## 1. Profiling decisions

| Check | Observed baseline / risk | Decision and rationale |
|---|---|---|
| Source counts & null IDs | 80 Parquet files; 235,920 raw rows across 12 tables; zero null IDs | Reconcile file rows to raw tables; preserve raw payload and metadata. A count match alone isn't a record-by-record checksum. |
| Duplicate payloads and versions | Items 38,756→38,754; payments 17,329→17,327; users 2,002→2,000; restaurants 241→120 | Distinguish business key from row version. Exact repeated business payloads collapse; for mutable orders/users/restaurants/payments choose latest business `updated_at`. Tied distinct latest values survive and fail uniqueness instead of guessing. |
| GPS receipts | 80,073 raw, 79,241 staged; 832 repeated ping IDs differed only in receipt timestamp; 11 headings outside [0,360) | Group identical observed payloads preserving first/latest receipt and count. 360→0; other invalid headings NULL with flags. Conflicting observations fail uniqueness. |
| Events | 77,490 events; repeated deliveries of the same observation can arrive in later files | Conserve first/last ingestion and receipt count. Keep event time for business reporting, not the arrival checkpoint. |
| Nullable milestones | Missing delivery/cancellation/other timestamps can be meaningful | Preserve NULL, don't fill with an invented date. Invalid chronology withholds duration; missing period coverage is reported. |
| Sheets | 14 candidate date/time/number casts passed the original profile | Blank-to-NULL, TRY_CAST, required field tests, chronological period checks. Commission stays percentage points. |
| Monetary types | Source floating point | Cast transactional monetary values to DECIMAL(18,4); round commissions to 2 decimals, one-cent comparison tolerance. |
| Relationship gaps | 220 support tickets with missing order; 1,995 order and 3,990 event records with unknown promo codes | Retain unmatched data, classify, and explicitly allow three known relationship warnings; new warnings/errors must block validation. |
| Raw PII / precision | Customer names, emails, phone numbers and exact GPS coordinates | Avoid unnecessary personal fields in analytic staging; restrict raw and required location data. Do not publish rows. |
| Date/effective history | Contract and campaign terms vary over time | Join using inclusive effective dates and a unique context candidate; unknown/ambiguous means unresolved. No arbitrary latest contract join. |
| Join explosion | One order may have many items, attempts and tickets | Aggregate each child independently before order joins; retain independent facts for detailed analysis. |

The source snapshot contained 959 more rows than the staging snapshot (0.406% of raw). This is a sum of different duplicate/receipt rules across tables, not a single data-loss measure. Receipt conservation tests reconcile GPS and app observation counts back to physical input. The profiling SQL lives in [sql/redshift/profiling](../../sql/redshift/profiling/), the implemented cleansing in [dbt/models/staging](../../dbt/models/staging/) and the assertions in [dbt/tests](../../dbt/tests/).

### Profiling commands (requires authorised warehouse, read-only)

Run from the root using the target AWS profile. The runner previews SQL without `--apply`; the commands below execute aggregate queries and consume warehouse resources.

```bash
for name in profile_repeated_ids profile_missing_values profile_relationships \
    profile_sheet_types profile_gps_conflicts profile_business_rules \
    profile_operational_date_coverage validate_staging_baseline; do
  uv run --locked python -m cdebite.warehouse.run_sql \
    "sql/redshift/profiling/$name.sql" --apply || break
done
```

## 2. Finance: metric definitions and validation

### Order-level formulas

The grain is one order. The input cost and contract tables have different grains, so the model pre-aggregates amounts and validates their ownership. An order qualifies for regular revenue when delivered, valid timestamps/monetary values, one reconciled successful payment, item reconciliation and exactly one valid effective-dated contract are present.

| Metric | Formula / treatment |
|---|---|
| Recorded order value | food subtotal − discount + delivery fee (reconciliation); source order total kept independently |
| Commissionable food | food subtotal − restaurant-funded discount |
| Commission revenue | round(commissionable food × commission percentage / 100, 2) |
| Platform revenue | commission revenue + delivery fee revenue (only eligible orders); non-delivered regular revenue = 0; unresolved eligibility = NULL |
| Restaurant food proceeds | commissionable food − commission revenue |
| Recorded successful payment amount | sum of distinct succeeded payment attempts; failed attempts preserved with zero succeeded amount, not revenue |
| Matched approved refunds | sum of approved platform-borne refund amounts referencing the order; pending separately |
| Scheduled base cost | valid shift seconds / 3,600 × base hourly rate |
| Observed order allocation | short same-order/courier GPS intervals (default <=300s), within lifetime and fully contained in a unique non-ambiguous shift; multiply allocated time by base hourly rate |
| Order contribution after known direct costs | eligible known platform revenue − matched approved refund cost − known observed allocated courier cost; missing allocated cost is coalesced to zero only for the partial known-cost contribution estimate, while the cost field stays NULL and the estimate remains explicitly labelled; unknown revenue propagates NULL |
| Available-snapshot contribution | known platform revenue − total known scheduled base cost − matched approved refunds − unmatched approved refunds |

The whole-snapshot calculation deducts all scheduled base cost once, including the allocated and unallocated parts. Order-level allocated cost is not subtracted again. This is a provisional estimate, not net profit: payment gateway fees, taxes, fixed overhead, actual bonuses, missing costs, refund disbursement timing, currency conversion and bank settlement are unknown. Source EUR payments are compared within the model's currency guard; operational sheets lack explicit currency and discount funding. The working assumption of a common comparable currency and restaurant-funded discount must be verified before financial use.

### Worked fixture — exact arithmetic

The synthetic [finance checker](../../checkers/check_finance_fixture.py) includes order A: delivered, subtotal 40, discount 6, 20% commission, delivery fee 4, approved refund 2, a two-hour shift at hourly rate 12 with 300 observed allocated seconds.

| Step | Calculation | Expected fixture result |
|---|---|---:|
| Order value | 40 − 6 + 4 | 38.00 |
| Food base | 40 − 6 | 34.00 |
| Commission | 34 × 0.20 | 6.80 |
| Platform revenue | 6.80 + 4 | 10.80 |
| Restaurant proceeds | 34 − 6.80 | 27.20 |
| Allocated courier cost | 300 / 3,600 × 12 | 1.00 |
| Known-direct-cost contribution | 10.80 − 2 − 1 | 7.80 |

Other fixture cases explicitly assert a cancelled order B (regular revenue 0, allocated cost 1, refund 3, contribution −4); duplicate successful payments on C leave revenue NULL; unresolved/ambiguous courier cost remains NULL. In the synthetic whole-snapshot test, known scheduled base cost 60 = allocated 2 + unallocated 58; matched approved refunds 5 and unmatched approved refunds 6 give 10.80 − 60 − 5 − 6 = **−60.20**. These numbers are not the live business P&L.

### Observed capstone findings

- 220 / 662 support tickets were unmatched = **33.23%**; 442 matched.
- Matched approved cost **9,006.11** + unmatched approved **4,586.35** = **13,592.46** in source units. Unmatched portion **33.74%** of total approved cost. That amount would disappear if tickets were inner-joined to orders.
- The original static order-grain reconciliation records 15,500 orders. Do not divide attempted payments by orders to infer settlement, or sum order amounts once per attempt.

### Verify on your authorised warehouse

```bash
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_finance_intermediate.sql --apply
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_dimensional_marts.sql --apply
```

Compare order count vs distinct order IDs; check revenue statuses, unresolved shifts and overlaps; reconcile intermediate and mart revenue/refund/shift aggregates. Use source monetary units until finance confirms common currency. Show revenue coverage (eligible and unresolved orders) together with partial known revenue. Tests [assert_finance_conservation.sql](../../dbt/tests/assert_finance_conservation.sql), [assert_finance_revenue_rules.sql](../../dbt/tests/assert_finance_revenue_rules.sql), [assert_unique_courier_cost_segments.sql](../../dbt/tests/assert_unique_courier_cost_segments.sql) and [assert_fact_amount_conservation.sql](../../dbt/tests/assert_fact_amount_conservation.sql) are hard checks.

**Recommendation:** investigate orphan ticket linkage and data retention; reconcile actual cash, discount funding and payable costs with finance. Publish known and unresolved amounts separately, not a false precise margin.

## 3. Delivery performance

| Metric | Calculation / denominator |
|---|---|
| Actual delivery duration | delivered_at − placed_at in seconds for valid measured order lifecycles |
| Placement-to-preparation, preparation-to-pickup, pickup-to-delivery | difference between observed milestones (preparation-to-pickup includes collection; no ready-time field) |
| Cancellation stage | last valid observed milestone before cancellation; not a reason code |
| P50/P90 | historical median/90th percentile of valid completed observations in preceding 28 days, ending strictly before the scoring week |
| Above-P90 rate | above historical P90 stage rows / benchmarked measurable stage rows; not all raw stage rows |
| Benchmark coverage | scored stage rows / measurable stage rows; show insufficient-history and unmeasurable separately |
| Orders per scheduled courier hour | placed order count / sum of scheduled shift overlap seconds × 3,600 in that order-bearing restaurant city-hour |
| Cancellation rate | cancelled orders / all placed orders in a defined placement cohort (not a delivered-order denominator) |

Preferred benchmark group is city/cuisine/distance/time band, minimum 20 historical samples, then city/hour band, then global/hour band. The synthetic checker lowers sample size to exercise branches. Do not benchmark with same-week or future deliveries. Restaurant city and straight-line coordinate distance are proxies, not actual road distance. Coverage uses prorated half-open shift intervals, not attendance. With no promise time, a P90 deviation is an anomaly, not a breached SLA or causal blame.

**Synthetic validation:** [check_delivery_fixture.py](../../checkers/check_delivery_fixture.py) verifies seven orders and four stage rows each (28), an earlier week without enough history, one measured preparation-to-pickup duration of 2,400 seconds versus a past P90 of 600 seconds, fallback to city-hour, cancellation last observed stage, withholding invalid chronology and a demand hour with 4 orders and 1,800 scheduled courier seconds = 8 orders/scheduled courier-hour. These outputs are deliberately constructed test scenarios.

**Documented capstone expectation:** 15,500 order timing rows and 62,000 observations/anomaly rows (four per order), preserving unmeasurable durations and insufficient history. Source GPS profiling found 832 extra receipts and 11 invalid headings; these affect confidence, not automatically the true delivery time. The retained evidence does not establish actual delay rates by city or actual bottleneck cause.

```bash
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_delivery_intermediate.sql --apply
```

Review benchmark scope and support; rank stage deviations only among comparable supported groups; use [mart_delivery_stage_daily](../../dbt/models/marts/analytics/mart_delivery_stage_daily.sql) and [mart_order_daily](../../dbt/models/marts/analytics/mart_order_daily.sql) for breakdown. Weight averages using duration sum / measured count, rather than averaging group averages. The delivery SQL tests verify conservation, benchmark chronology/fallback, valid stages and shift prorating.

**Recommendation:** prioritise a drill-down of high-P90 stages with adequate sample size and low pickup coverage; capture promised delivery, meal-ready and actual courier attendance/route events before changing contractual SLAs or allocating blame.

## 4. Marketing and session funnel

| Metric | Rule |
|---|---|
| Verified campaign attribution | Recorded transactional promo code, positive recorded discount, unique context and amount match (campaign interval, restaurant city, minimum subtotal, fixed/% discount within one cent), no conflicting linked event code |
| First observed purchase | Earliest qualifying delivered and single reconciled successful-payment order for customer; not lifetime first |
| Campaign participant | Distinct customer + campaign pair beginning on first qualifying campaign purchase |
| Mature 30-day repeat rate | Mature participants with qualifying later purchase within 30 days / mature participants. Exclude incomplete follow-up from denominator; if none mature, NULL |
| Mature non-discount repeat rate | Mature participants with a qualifying non-discounted repeat / mature participants |
| Observed session | Distinct user_id + session_id, not session_id alone |
| Funnel milestones | Strictly increasing event timestamps: open → view restaurant → add item → checkout → order placed |
| Verified-order session rate | Sessions with verified ordered event (matching transaction order ID and customer) / opened sessions |
| Step conversion | Distinct sessions at the next valid stage / distinct sessions at previous valid stage; zero denominator NULL |

Promo-only events and amount-only guesses are not primary attribution. Unknown or ambiguous discounts remain visible. The matching order event does not demonstrate payment/delivery. A user's same-time events cannot be arbitrarily sorted into a convincing sequence. Daily distinct users cannot be summed into global distinct users. Campaign pairs can repeat a customer across multiple campaigns.

**Synthetic validation:** [check_marketing_fixture.py](../../checkers/check_marketing_fixture.py) tests unique primary attribution, missing/ambiguous candidates and contradictory event evidence; P1 has one mature participant with repeat purchase (1/1 = 100%), P2 has no mature participant (NULL, not 0%). It checks six customer-sessions across five users, two users sharing the same session identifier, strict tie and gap handling, four opened sessions and one verified-order session (1/4 = 25%). None of these test rates is an observed marketing performance rate.

**Recorded profiling findings:**
- 1,995/15,500 orders have unknown promo codes (12.87%); 3,990/77,490 app events have unknown promo codes (5.15%).
- Observed events: app_opened 15,495; restaurant_viewed 15,498; item_added 15,498; checkout_started 15,499; order_placed 15,500 (sum 77,490). This is likely transaction-linked rather than the complete shopper population; the 31-day extract limits mature 30-day cohorts. Raw event counts do not represent unique sessions or the funnel sequence.

```bash
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/profiling/validate_marketing_intermediate.sql --apply
```

Review attribution exceptions, cohort maturity, identity-null events, event-count conservation, observed stop statuses, sequence gaps and verified order link counts. Use only the `all_snapshot` row of the funnel for whole-snapshot measures; daily rows are separate scopes. Cohort numerators/denominators are in [mart_campaign_retention.sql](../../dbt/models/marts/analytics/mart_campaign_retention.sql); funnel fractions in [mart_session_funnel.sql](../../dbt/models/marts/analytics/mart_session_funnel.sql).

**Recommendation:** collect complete pre-purchase event population and promo exposure/spend plus a reliable campaign identity/funding contract. Use mature comparable cohorts and future experiments/control groups before interpreting descriptive retention as causal lift or ROI.

## 5. Verification matrix and what has not been independently measured here

| Evidence | What it supports | What it does not establish |
|---|---|---|
| Static baseline: 80 files, 12 tables, 235,920 raw, 234,961 staged | Row reconciliation and documented cleaning | Live present-day counts or cryptographic equality of every record |
| 61-model, 331-test original dbt checkpoint (3 accepted known warnings) | Original validated graph state; relationships intentionally diagnosed | Certified financial accounting or a guarantee that every new version is valid |
| Fixture checkers and CI | Deterministic metric logic, grain, NULL boundaries, failure modes, manifest parse | Live Redshift execution of a new commit, real-world finance/courier outcomes |
| 5 verified snapshot inventories, 62 immutable telemetry files skipped | Original preflight evidence matches expected rows/keys | Completeness of future log formats or independently proven current state |
| 28-task successful master run (27 Dec 2026, 19m45s) | A successful live local end-to-end orchestration run | Recovery under every failure or managed cloud deployment |
| GitHub Actions #1 and #2 green (51s/54s, 28 Dec 2026) | Original PR and merge validation at source revision 4a63c80 | Automatic registry delivery or public snapshot CI before it is rerun |

Current live platform revenue, whole-snapshot contribution, actual stage anomaly percentages and actual cohort/session conversion results require the aggregate read-only queries above. This submission also includes a compact new query combining the principal metrics from marts (it has not been executed against the private warehouse here):

```bash
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/profiling/capstone_kpi_summary.sql --apply
```

Interpret fraction values as proportions (multiply by 100 for percentages); keep denominators and unknown values visible. The script emits no individual records. The submission does not substitute synthetic numbers for those outcomes. Treat the figures in this report as recorded static baseline/fixture evidence, not a fresh query of the private warehouse.
