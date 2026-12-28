# CDEBite — Redshift SQL loading

## Layout

SQL stays in version-controlled files; Python handles authentication,
statement splitting, submission, polling and result output.

Each dataset has two files:

- `initial_load.sql`: create the schema, create the table and copy S3 Parquet
  data, in that order.
- `validate.sql`: reconcile the loaded table against the recorded baseline.

`sql/redshift/validate_all.sql` reconciles all twelve raw tables together.

## Run the SQL

Install the locked project dependencies from the repository root:

```bash
uv sync --locked
```

Preview the statements without contacting AWS:

```bash
uv run python -m cdebite.warehouse.run_sql sql/redshift/orders/initial_load.sql
```

For a **new, empty warehouse installation only**, run the initial-load script:

```bash
uv run python -m cdebite.warehouse.run_sql sql/redshift/orders/initial_load.sql --apply
```

The existing CDEBite warehouse already contains its initial snapshot.
Do not repeat those loads when installing this refactor. CREATE TABLE
deliberately fails if its target already exists, rather than silently
appending the same snapshot. Do not drop tables to retry an initial load.

Validate an existing table (read-only query):

```bash
uv run python -m cdebite.warehouse.run_sql sql/redshift/orders/validate.sql --apply
```

After all twelve tables exist, validate the complete baseline:

```bash
uv run python -m cdebite.warehouse.run_sql sql/redshift/validate_all.sql --apply
```

Use the same file pattern for the other datasets. Pass a specific SQL file,
not a directory. During a fresh initial load, keep ingestion paused/manual
until reconciliation finishes. If S3 changes, inspect it again before
updating the expected counts.

## How the runner works

- sqlparse separates statements without naively splitting on semicolons
  inside strings or comments. It is not a Redshift syntax validator.
- One statement uses execute_statement. Multiple statements use
  batch_execute_statement, in their original order, as a single transaction
  by default. The Data API allows up to 40 statements in a batch.
- Preview shows the SQL and statement count, but never connects to AWS.
  Apply mode shows a concise execution summary and any query results.
- The AWS profile is checked against the expected target account.
- Avoid explicit transaction-control statements and operations that commit
  implicitly, such as TRUNCATE, in a transactional SQL batch.
- A failure returns a nonzero exit code. A timeout or keyboard interruption
  does not cancel an already-submitted query; check the statement ID first.
- The runner accepts trusted project SQL only. These scripts are initial
  loads, not incremental or refresh routines.

## Baseline and validation

The following counts are from the inspected S3 landing area and the
successful initial Redshift reconciliation on 23 December 2026.

| Dataset | Source | S3 files | Expected rows | Identifier | Repeated non-null IDs |
|---|---|---:|---:|---|---:|
| couriers | Supabase | 1 | 150 | courier_id | 0 |
| order_items | Supabase | 3 | 38,756 | order_item_id | 2 |
| orders | Supabase | 1 | 15,500 | order_id | 0 |
| payments | Supabase | 3 | 17,329 | payment_id | 2 |
| restaurants | Supabase | 3 | 241 | restaurant_id | 121 |
| users | Supabase | 3 | 2,002 | user_id | 2 |
| courier_shifts_incentives | Google Sheets | 1 | 3,472 | shift_id | 0 |
| marketing_campaigns_promos | Google Sheets | 1 | 5 | campaign_promo_id | 0 |
| restaurant_commission_contracts | Google Sheets | 1 | 240 | contract_id | 0 |
| support_refunds_disputes | Google Sheets | 1 | 662 | ticket_id | 0 |
| app_events | Telemetry | 31 | 77,490 | event_id | 0 |
| driver_gps_pings | Telemetry | 31 | 80,073 | ping_id | 832 |
| **Total** | | **80** | **235,920** | | **959** |

All twelve tables matched their S3 row-count baselines, with zero null
identifiers. The repeated GPS identifiers warrant investigation: a repeated
identifier is not proof of an identical duplicate event. Preserve these
records at the raw layer.

The validation queries report counts and identifier statistics. PASS applies
only to row counts in the combined report; it is not a record-by-record
comparison or an automated failure gate.

## Data types and loading decisions

- Column order matches the source Parquet schema.
- Airbyte metadata retains its four source fields. Nested metadata uses
  SUPER and SERIALIZETOJSON.
- String widths are provisional and should be narrowed after profiling.
  VARCHAR(65535) is the table limit in bytes, not a guarantee all values fit.
- TIMESTAMP fields are treated as UTC. DOUBLE PRECISION preserves source
  floating-point fields; monetary decimals are a downstream transformation.
- Google Sheets business values remain strings. dbt will parse and cast them.
- Telemetry partition keys remain in S3 paths rather than being added to
  COPY targets. The physical event and ping timestamps remain available.
- No deduplication or incremental loading is performed here. The next
  feature will implement safe repeatable loads before orchestration.

## Offline tests

```bash
uv run --locked python -m unittest discover -s tests -p 'test_run_sql.py' -v
```

These tests verify splitting, batch selection, failure handling and the file
layout using mocked AWS calls. They do not connect to Redshift.
