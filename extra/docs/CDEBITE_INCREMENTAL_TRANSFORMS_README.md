# Registry-driven incremental transformation control (phase 1)

## Why this strategy

The raw loader commits COPY and file registry rows together. Append streams are
immutable-file append; snapshots replace both the source table and registry membership
in a transaction. Raw data does not expose the warehouse file/load_id on every row,
so a true row-level ingestion watermark cannot safely restrict raw scans.

A fingerprint of the *entire committed file membership* per dataset acts as the
change checkpoint. It includes load ID, registration time and object identity.
A late old event in a newly committed file changes the fingerprint immediately. It
does not depend on event_date, updated_at maxima or a strictly-greater timestamp filter.
The event timestamp remains the business reporting date; the registry is the ingestion
change signal. This handles same-timestamp file arrivals and snapshot replacement.

## Processing contract

1. Plan reads control.loaded_files for the actual pipeline bucket and validates
   expected 12 datasets and their append/snapshot modes. Compare canonical per-dataset
   digests against three layer checkpoint scopes and a hash of project transformation
   definitions. No changed data/code => no dbt work.
2. For changed sources, select dbt source descendants with source:<name>.<table>+.
   On initial configuration or model/test code changes, build and test the full graph.
   Existing staged data and warehouse tables are not dropped.
3. Mutable orders, users, restaurants and payment attempts choose latest business
   updated_at using DENSE_RANK. Equal-time different payloads survive and fail the
   unique test; a mixture of dated and undated versions fails a new source test.
   An old version arriving later does not overwrite a newer business version.
   Exact immutable item records and GPS observations follow the existing staging rules.
   App events aggregate repeated receipts of the same observed payload, preserving
   first/last ingestion and receipt count. Conflicting event payloads fail uniqueness.
4. Pilot three stable-key facts: fact_orders, fact_payment_attempts,
   fact_customer_sessions. Use dbt-redshift incremental_strategy=merge with the
   existing unique key. Construct complete current candidate rows, then EXCEPT
   against the previous target (NULL-safe set difference), passing only changed/new
   rows to MERGE. This intentionally scans the candidates; it is dataset-triggered,
   row-delta MERGE, not a claimed row-level ingestion-watermark optimization.
   No changes to fact schemas. Key changes/deletions are not supported by MERGE:
   old-only/missing keys block checkpoint advancement. Correct/publish via reviewed
   targeted rebuild, never silently delete.
5. Other facts, dimensions, aggregates, effective-date joins, historical delivery
   benchmark windows, and campaign/session-derived aggregates retain full
   affected-model rebuild behaviour. Cohort, city-hour and snapshot-based
   membership can disappear; insert/update alone would leave stale rows.
6. A successful dbt build (models + tests) and unchanged before/after registry
   fingerprints and code fingerprint are required. Existing three relationship
   warnings (unknown promo codes and unmatched support tickets) are explicitly
   permitted; any new warning, error or skip blocks checkpoint. Exact warning IDs
   match earlier manifest, and unexpected statuses fail closed.
7. Commit 36 checkpoint records (12 datasets x 3 layers) in one Redshift Data API
   transaction, with a locked optimistic guard against concurrently changed
   checkpoint metadata. Separate layer metadata advances together only after all
   selected dependencies/tests succeed. Failure leaves the previous checkpoint,
   so retry compares against the last validated state. No intermediate checkpoint
   is claimed for a partially successful dbt build.

**Concurrency and publication:** run ingestion and transformations serially,
with one writer; local file lock prevents simultaneous local transform runners,
not other machines/raw writers. Before/after registry check detects concurrent
committed loads but does not create a multi-model shared snapshot. The model
transactions in dbt are individually committed. Do not serve affected marts as
a new validated release until the successful checkpoint; atomic multi-model
publication/versioned schemas are a future production improvement. Directly
changing raw tables outside the registered loaders is not supported.

## Non-destructive installation

Do this from the reviewed feature branch after dimensional validation. The ZIP
adds only new files and contains an explicit patch for eight existing SQL files.
Check the patch before applying; if an original file differs, stop and review
rather than force overwriting it.

```bash
git status -sb
unzip -l cdebite_incremental_transformations.zip
unzip -n cdebite_incremental_transformations.zip
git apply --check patches/incremental_dbt.patch
git apply patches/incremental_dbt.patch
git diff --stat
uv run python tests/test_transform_incremental.py
uv run python checkers/check_incremental_fixture.py
```

Offline tests validate registry change detection (including late file and snapshot),
no-op, missing checkpoints, code changes, warning/error checks and optimistic
checkpoint guard. The synthetic staging/delta fixture exercises actual staged
order/app-event SQL (SQLite equivalents), conflicting versions, receipt counts
and NULL-safe candidate diff. These are not Redshift MERGE integration tests.

## Create control metadata and preview

Create the small checkpoint table once. This does not reset any existing state.

```bash
uv run python -m cdebite.warehouse.run_sql sql/redshift/control/create_dbt_layer_checkpoint.sql --apply
uv run python -m cdebite.warehouse.transform_incremental
```

Expected first plan: missing_or_incomplete_checkpoint, full_graph true. No dbt
model is run by the plan. The initial apply must validate the new staging and
incremental configuration; it does not adopt stale pre-change test artifacts.

**Do not run the first full graph if the daily Redshift allowance is exhausted.**
This first integration build is intentionally a once-only full graph (61 models
plus tests) on the static baseline; subsequent no-change plans skip transformation.
If the initial run is too expensive or interrupted, the state is not advanced;
resume with a reviewed run after the daily reset.

With SSM tunnel open and all source loads completed:

```bash
uv run python -m cdebite.warehouse.transform_incremental --apply --threads 1
uv run python -m cdebite.warehouse.run_sql sql/redshift/control/read_dbt_layer_checkpoint.sql --apply
uv run python -m cdebite.warehouse.transform_incremental
```

Expected: successful build + checkpoint commit, then 36 checkpoint rows;
immediately following plan returns NO-OP if raw registry and code unchanged.
Use target dev as explicitly supplied by the runner. A connection timeout
or Data API timeout after submission does not establish a rollback;
check printed statement/run status before repeating. If the checkpoint
table or schema permission is missing, use the approved existing access setup,
not broad administrator grants. No credentials are included in the package.

## Integration validation still required

After the unchanged baseline revalidates, run a new isolated controlled fixture
in a dedicated test source/warehouse schema to confirm insert/update and repeat
MERGE behavior with known keys, late receipt and snapshot corrections. Do not
inject fake business records into production raw tables. This delivery includes
offline fixtures, not a live Redshift changed-row integration result. Full
row-level scan pruning needs explicit raw row load lineage or a separate
change-key ledger, which is not currently available; no claim of that optimization.

Reference: https://docs.getdbt.com/reference/resource-configs/redshift-configs
(the Redshift adapter supports merge as an incremental materialization strategy).
