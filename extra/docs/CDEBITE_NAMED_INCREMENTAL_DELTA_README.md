# Named, null-safe incremental row delta

## Observed live test outcome

Baseline and changed batches successfully validated all 18 nodes each, but changed
batch replay failed in fact_payment_attempts: EXCEPT types character varying and
numeric cannot be matched. The previous candidate comparison used SELECT * on each
side of EXCEPT, whose columns are paired by position. The error establishes a set
operator type incompatibility; the precise reason Redshift chose incompatible
positions/types on replay is not conclusively established without the execution plan
and relation metadata from that failing instant. The isolated fixture has already
demonstrated the value of testing a changed batch AND a repeat.

## Fix

All three pilots now join current candidate rows to the existing target by their
unchanged unique keys. The existing target's column metadata is read through dbt's
adapter, and attributes are compared by quoted column name with explicit NULL
transitions. No hashing or lossy type coercion is used. Only candidate rows that are
new or have at least one different attribute are sent to MERGE.

* Keep the candidate's complete projection, so newly added columns remain visible
  to dbt's on_schema_change='fail' contract.
* Missing target column metadata fails closed; removed/renamed candidate columns
  cannot silently produce a delta.
* The existing key-set test still blocks stale/deleted keys; this is not a delete
  strategy. Unique keys and source grain are still required.
* The discovery and comparison intentionally scan complete candidates. Do not
  treat this as row-level source scan pruning.
* The old production checkpoint remains a record of the last validated code
  version. The controller will detect the SQL changes and demand a full graph
  validation before committing a new code fingerprint.

The patch changes three fact models and two local checkers, not staging, business
logic, checkpoint table, Terraform, raw records or existing fact table schemas.
The old checker assertion for positional EXCEPT is replaced. The live checker now
preserves the failed artifact before schema cleanup.

## Safe install and test

From the repository root on the feature branch:

    unzip -n cdebite_incremental_named_delta_fix.zip
    git apply --check patches/incremental_named_delta.patch
    git apply patches/incremental_named_delta.patch
    uv run python checkers/check_incremental_fixture.py
    uv run python checkers/check_redshift_incremental_fixture.py

If the patch check fails, stop and review local file differences. Do not force
overwrite. The above offline checks cost no warehouse compute.

Check if the earlier fixture schema remains (read only):

    uv run python -m cdebite.warehouse.run_sql sql/redshift/profiling/list_incremental_fixture_schemas.sql --apply

A remaining fixture schema requires a reviewed cleanup, not automatic deletion.

With SSM tunnel active and sufficient daily compute allowance:

    uv run python checkers/check_redshift_incremental_fixture.py --apply

Expected: baseline, changed, and unchanged replay PASS, actual MERGE statements
confirmed by the dbt debug log, cleanup, then final PASS. If anything fails,
preserve its output and the printed local fixture evidence directory. Do not run
the full controller until live replay passes.

## Verification note

Offline staging, delta and simulated replay succeeded against the earlier model
packs, including a test in which every existing pilot's physical columns were
deliberately reversed before the third batch (2 new/changed candidates for each
pilot in batch two; zero in the unchanged replay). SQLite is not Redshift, so
the live Redshift adapter replay is still required. The original code compiled
and operated in the first two live batches; this patch isolates the positional
set-comparison issue without assuming why the engine surfaced it only on replay.
