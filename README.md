# CDEBite — Unified Food Delivery Data Platform

**A data engineering capstone by Oluwaseyi Odude**

I built CDEBite to bring together the data a food delivery company needs to understand its orders, deliveries, customer behaviour and costs. The starting point was a collection of transactional records in PostgreSQL, operational spreadsheets and application/GPS events in S3. Each source tells only part of the story. For example, an order marked as delivered does not, by itself, tell us whether its payment was reconciled, which commission agreement was applicable, or how much courier time and refund cost should be attributed to it.

The result is a working, batch-oriented data platform: data lands in S3, is loaded into a private Amazon Redshift Serverless warehouse, is cleaned and modelled with dbt, and is orchestrated through a guarded Airflow DAG. I also packaged the runtime in Docker and added automated, offline regression tests in GitHub Actions.

This is a capstone implementation designed with production concerns in mind, not a claim that it is already a fully managed production service. The source extracts are static; the pipeline was designed to handle new files and corrected records, and tested both with the available data and isolated synthetic scenarios. This public edition contains no original source records, access credentials or private installation history.

## What the project addresses

| Business problem | What I built |
|---|---|
| Unclear profitability of individual orders | An order-grain profitability fact, effective-dated commission matching, payment reconciliation, approved refunds and an estimate of observed courier cost. |
| Unexplained delivery delays | Lifecycle stage measurements, historical P50/P90 benchmarks, cancellation-stage observations and scheduled courier coverage by city and hour. |
| Unverified marketing and funnel outcomes | Transaction-supported promo attribution, first-observed and repeat purchases, mature 30-day cohorts and a timestamp-ordered, transaction-linked session funnel. |
| Unreliable reporting across systems | Raw-to-staged reconciliation, file-level idempotency, duplicate and conflicting-record rules, data-quality tests, explicit exceptions and validated processing checkpoints. |

## Implemented architecture

![Implemented CDEBite architecture: source systems, local orchestration, S3 and private Redshift](extra/docs/figures/cdebite_architecture.png)

The local runtime (WSL/Docker Desktop) runs Airbyte, Python, Airflow and the dbt client. The target cloud account is in `eu-north-1`; the source telemetry bucket is in a separate AWS account in `eu-central-1`. The Redshift workgroup sits in three private subnets. A small EC2 bridge in a dedicated public subnet has no inbound access; AWS Systems Manager forwards the local dbt connection to the private workgroup with TLS hostname verification. SQL loading uses the Redshift Data API, not the tunnel. Terraform provisions the target AWS infrastructure.

The Docker image was manually published to a private registry. GitHub Actions builds and tests the runtime without live cloud credentials. Continuous delivery, cloud-hosted orchestration and BI dashboard publishing are **not part of this submission**.

## Sources and ingestion

| Source | Dataset | Raw rows | Staged rows | Warehouse load mode |
|---|---|---:|---:|---|
| Supabase / PostgreSQL | orders | 15,500 | 15,500 | Append |
| | order_items | 38,756 | 38,754 | Append |
| | payments | 17,329 | 17,327 | Append |
| | users | 2,002 | 2,000 | Append |
| | restaurants | 241 | 120 | Append |
| | couriers | 150 | 150 | Snapshot |
| Google Sheets | courier_shifts_incentives | 3,472 | 3,472 | Snapshot |
| | marketing_campaigns_promos | 5 | 5 | Snapshot |
| | restaurant_commission_contracts | 240 | 240 | Snapshot |
| | support_refunds_disputes | 662 | 662 | Snapshot |
| Source S3 / Parquet | app_events | 77,490 | 77,490 | Append |
| | driver_gps_pings | 80,073 | 79,241 | Append |
| **Total** | **12 datasets** | **235,920** | **234,961** | **7 append + 5 snapshot** |

These are the recorded initial snapshot figures from 23 December 2026, not guarantees about future runs. The initial 80 Parquet files reconciled to all 12 raw tables with no null identifiers. The staging difference of 959 rows represents duplicate business payloads and GPS receipt consolidation, not 959 automatically deleted business events. Raw records are retained.

Airbyte uses five manually scheduled connections: one for Supabase and four for the spreadsheets. Five transactional streams use incremental append, couriers and all four Sheets streams use full-refresh overwrite. Telemetry is copied in Parquet format, preserving source partitions. A full refresh is not treated as append: it needs a complete verified inventory before warehouse replacement.

## How data is processed

1. **Land:** Airbyte writes to `raw/supabase/` and `raw/google_sheets/`; Boto3 copies telemetry into `raw/telemetry/` while preserving event paths and source metadata.
2. **Load:** Redshift COPY reads exact new-file manifests using a dedicated IAM role. A transaction registers the successful files in `control.loaded_files`; failed copies do not advance the registry. Snapshot refreshes validate complete membership and row counts before replacing the table and its registry membership together.
3. **Clean:** 12 dbt staging views standardise text, cast spreadsheet values, retain genuine NULLs, resolve latest mutable versions with business timestamps and distinguish duplicate GPS receipts from conflicting payloads.
4. **Enrich:** 27 intermediate models join data at the correct grain, using pre-aggregated children rather than joining payment attempts, order items and support tickets directly into an order-level result.
5. **Serve:** 22 mart models (8 dimensions, 9 facts, 5 analytical aggregates) expose order, payment attempt, ticket, shift, session, campaign and delivery-stage grains for analysis.
6. **Validate:** The transformation controller compares committed file fingerprints and code changes with separate layer checkpoints. It selects affected descendants, runs dbt tests and advances 36 checkpoint records only after the selected build validates. Three facts use key-based, null-safe incremental MERGE; other affected models rebuild where replacement/deletion can change their membership.

I chose file identities rather than a strict maximum business timestamp as my processing checkpoint. A late file may contain an old timestamp, so filtering everything after the latest timestamp could lose legitimate events. The trade-off is that the three MERGE facts still compare complete candidate projections. This is idempotent, dataset-triggered incremental processing, not row-level scan pruning or source CDC.

### Data model

| Analytics model | Grain / use |
|---|---|
| `fact_orders` | One order; reconciled value, profitability, delivery and purchase context |
| `fact_payment_attempts` | One payment ID; preserves failed and successful attempts separately |
| `fact_order_items`, `fact_support_tickets` | One item / ticket; avoid order-value duplication; retain orphan tickets |
| `fact_courier_shifts`, `fact_courier_city_hour` | Shift / demand-bearing city-hour; scheduled capacity and coverage |
| `fact_delivery_stages` | Order + stage; measured duration and supported historical score |
| `fact_customer_sessions` | Customer + session; ordered milestones and independent order link |
| `fact_campaign_participation` | Customer + campaign; observed retention window |
| `mart_order_daily` | Placement date + restaurant city + cuisine |
| `mart_finance_snapshot` | Whole available snapshot; known revenue less approved refunds and scheduled capacity |
| `mart_delivery_stage_daily` | Daily city/cuisine/stage; measured and benchmarked denominators |
| `mart_campaign_retention` | Campaign + cohort date + customer type; mature repeat-purchase rates |
| `mart_session_funnel` | Daily and all-snapshot scopes; customer-session funnel counts |

The dimensions cover customers, restaurants, couriers, campaigns, effective-dated contracts, dates, cities and delivery stages. Transactional customer identities are kept stable; I deliberately do not put customer names, email addresses or phone numbers into the analytical staging views.

## Business calculations, findings and recommendations

The finance logic uses a conservative recognition policy: a delivered order with one reconciled succeeded payment, valid lifecycle/amounts and a unique effective contract qualifies for platform revenue. Commission is calculated on the discounted food subtotal, and the platform receives the delivery fee. This is a documented capstone assumption, not audited accounting policy.

For a fixture order with food subtotal 40, restaurant-funded discount 6, delivery fee 4 and commission 20%, the commission is 6.80 and platform revenue is 10.80; approved refund 2 and observed courier cost 1 leave a known-direct-cost contribution estimate of 7.80. The finance test asserts these numbers. At the whole-snapshot level scheduled base cost is deducted once, rather than subtracting both allocated cost and the whole shift cost.

The recorded profiling/reconciliation produced several useful findings:

- **Refund reconciliation:** 220 of 662 support tickets (33.2%) had no matching order in the extract. Matched approved refund cost was 9,006.11; unmatched approved cost was 4,586.35, totalling 13,592.46 in source monetary units. Orphan refunds represented 33.7% of approved cost. I would prioritise investigating missing order history and making order linkage mandatory in the support process rather than dropping these tickets.
- **Payments and versions:** 17,329 payment rows reduced to 17,327 staged payment attempts. Legitimate retries remain separate transactions. Deduplicate only repeated versions/payloads; never sum attempts as platform revenue.
- **Promo attribution:** 1,995 of 15,500 orders (12.9%) had an unknown promo code, as did 3,990 of 77,490 app events (5.1%). Improve campaign-code governance, capture discount funding and preserve unattributed discounts as their own group.
- **Delivery evidence:** of 80,073 GPS receipts, 832 repeated IDs represented repeat receipt timestamps; 79,241 observation rows remain. Eleven raw headings were out of range. Use historical stage deviations and coverage gaps to prioritise an investigation; introduce meal-ready timestamps, promised delivery times and actual payroll/attendance before assigning blame or quoting an SLA.
- **Funnel coverage:** the source contained almost one of each of the five event types per order (77,490 events, including 15,500 order_placed events). This likely underrepresents non-purchasing users. I would collect anonymous/pre-purchase traffic and campaign exposure before claiming general conversion, abandonment or causal marketing ROI.

The new [aggregate KPI summary query](sql/redshift/profiling/capstone_kpi_summary.sql) provides a compact way to regenerate the principal indicators. See [KPI validation and evidence](extra/docs/CAPSTONE_KPI_VALIDATION.md) for exact formulas, worked fixture cases, verification queries, denominators and evidence boundaries. I distinguish measured static-source findings from fixture examples. The aggregate finance, delivery and marketing output can be regenerated with the supplied read-only SQL; I do not invent live dashboard figures that are not in the retained evidence.

## Validation and reliability

| Check | Recorded outcome |
|---|---|
| S3 → raw reconciliation | 12 datasets, 80 files, 235,920 rows, zero null IDs |
| Staging | 234,961 rows; 959 raw-to-stage difference explained |
| dbt baseline | 61 models and 331 tests; three explicitly accepted relationship warnings in the documented baseline |
| Snapshot API evidence | Five previously successful job attempts matched their reviewed inventories (150, 3,472, 5, 240, 662 committed rows) |
| Telemetry no-change preflight | 62 existing files skipped, 0 new |
| Airflow master live run | 28 tasks succeeded; 19m 45s on 27 December 2026 (`apply=true`) |
| Runtime smoke / CI | Local offline regression suite passed; PR CI 51s and merged-main CI 54s on the private project, 28 December 2026 |

The unchanged-data replay was designed not to duplicate registered files. In development, an isolated Redshift MERGE replay exposed a positional column comparison issue; I replaced it with named-column comparisons and explicit NULL transitions. Offline tests cover new keys, changed values, reordered columns, NULL transitions and an empty delta on replay. This is not a claim that every cloud failure or recovery scenario has been tested. The live Airflow run preceded the container dependency update; CI does not run a new cloud build.

## Reproduce the project

There are two ways to reproduce it.

**Offline (recommended for assessors):** no AWS or source-system access is required. Install Docker, then run from the repository root:

```bash
docker build -f docker/Dockerfile --build-arg UV_VERSION=0.12.17 \
  --tag cdebite-runtime:ci .
bash docker/run_ci_checks.sh cdebite-runtime:ci
```

The build needs internet access for packages and base images. Test containers have networking disabled. They exercise synthetic data, the application's offline tests and dbt parsing, and produce no live data writes. Expected final line: `CDEBITE CI PASSED: image, offline regression suite and dbt parse.`

**Full cloud implementation:** access to equivalent authorised datasets, two correctly configured AWS profiles, Google Sheets/Supabase credentials and local Airbyte are required. See the step-by-step [reproduction guide](extra/docs/CAPSTONE_REPRODUCTION.md). The public configuration contains placeholders; never apply Terraform or run live commands against placeholders or someone else's existing infrastructure.

## Repository layout

```text
.github/workflows/   GitHub Actions CI checks
airflow/             DAGs and local/API control scripts
checkers/            Synthetic tests, evidence and data profiling checkers
dbt/                 Staging, intermediate, marts, tests and profile template
docker/              Runtime image, smoke test and offline CI runner
extra/docs/          Architecture, submission guides and earlier engineering notes
scripts/             SSM bridge and fresh baseline seed helper
sql/redshift/        Initial load, validation, incremental/snapshot and profiling SQL
src/cdebite/         Python ingestion, SQL, snapshot and transformation controllers
terraform/           State bootstrap, environment and infrastructure modules
tests/               Offline unit tests
pyproject.toml       Python project and dependency declarations
uv.lock              Locked Python dependency graph
```

## Security, limitations and next steps

I kept Redshift private, used separate source/target identities with account guards, encrypted and blocked public access on S3, scoped the COPY role to raw/manifests and used temporary warehouse credentials through the SSM connection. The Airbyte application secret is stored locally outside Git with restrictive permissions. Docker includes an allowlisted build context and uses a non-root user; the CI workflow does not mount cloud credentials.

There are important limitations. Airbyte uses a local deployment and a version-sensitive job-information API; the master guard is local, not a distributed lock. The source extracts are static and the warehouse builds are not one cross-system transaction. Currency, discount funding, payroll, bonus eligibility, refunds paid, meal-ready time, route distance and the complete traffic population are not independently confirmed. Contribution is provisional, not an audited net margin; benchmarks are not SLAs and campaign retention is descriptive rather than causal.

My next steps would be to parameterise environment settings instead of replacing installation literals, introduce source change lineage and distributed orchestration/locking, publish versioned validated marts atomically, and add alerting, freshness checks, warehouse-backed integration CI and a BI semantic layer. I would also automate image publication only after CI on main, rotate the Airbyte access key or adopt short-lived workload identity, and move Airflow metadata to PostgreSQL for managed operation when the workload justifies it. More infrastructure is not automatically a better solution for a small batch capstone.

See [security, publication checklist and future work](extra/docs/CAPSTONE_SECURITY.md) for the trade-offs and public-release boundary.

---
**Submission scope:** implemented ingestion, provisioning, storage, warehouse loading, modelling, incremental control, orchestration, container packaging and CI. Continuous delivery, automated AWS execution, dashboards and production monitoring remain future work. No actual source records or private configuration are distributed here.
