# CDEBite master DAG — verified ingestion to validated marts

## Prerequisites

- Repository branch `feat/airflow-orchestration`, with the existing two DAGs,
  warehouse loaders, snapshot evidence package, unified preflight and
  structured log adapter installed. Do not overwrite those working files.
- Both live preflights passed: structured log API/inventory regression and
  telemetry plan (62 existing files, zero pending on 27 December 2026).
- Airbyte is healthy; all five connections remain manually scheduled.
- The private Redshift SSM tunnel, both AWS profiles, Airflow and Airbyte
  credentials are available. The Airflow worker uses the existing local uv
  project environment via `airflow/scripts/local_env.sh`.
- Pause both legacy DAGs `cdebite_airbyte_to_landing` and
  `cdebite_warehouse_landed_to_marts` and ensure no runs are active. Do not
  trigger the legacy DAGs, manual Airbyte syncs or other writers during a
  master run. Pausing a DAG does not stop an already running task.

## Install and validate

From the repository root:

    unzip -l cdebite_master_dag.zip
    unzip -n cdebite_master_dag.zip
    uv run python checkers/check_master_dag.py

Expect 25 offline tests passing. The ZIP is additive: it creates one new DAG,
one new control/evidence script, a checker, and this README. No existing SQL,
dbt models, DAGs, API adapters or loader scripts are overwritten.

Source the existing Airflow environment if using the CLI:

    source airflow/scripts/local_env.sh
    "$AIRFLOW_BIN" dags list-import-errors

The new `cdebite_master` DAG is manual and paused on creation. It contains 28
tasks, has one active task and one active run, and no automatic write retry.

## First run: plan only

In the Airflow UI, pause the two previous DAGs and verify they have no active
runs. Unpause `cdebite_master`, trigger it manually with:

    {"apply": false}

This checks the private warehouse connection, Airbyte stream configuration
and idle state, reconciled baseline snapshots, registered append-file
immutability, telemetry metadata, and the transformation plan. It does not
start a source sync, create a snapshot inventory, transfer telemetry, submit
COPY, execute dbt builds, update registry/control checkpoints, or create the
live-run guard. It may perform read-only Redshift queries, S3 HEAD/LIST and
Airbyte token requests. A snapshot already requiring review blocks the plan
and any new live master run.

Expected last task log:

    MASTER PLAN COMPLETE: no source sync, S3 write, COPY or checkpoint update.

Check all 28 tasks are green. Do not trigger the first live run until this
plan has been reviewed.

## Live run (only after dry-run review)

Trigger the same DAG with:

    {"apply": true}

This explicitly authorizes source syncs, telemetry landing, automatic snapshot
refreshes using newly verified evidence, incremental COPY and dbt.
It does not approve fabricated or ambiguous inventories.

1. Check the connection, existing landing state, Airbyte and telemetry.
2. Acquire the active master guard.
3. Submit the five Airbyte connections serially; one submission receipt per
   run and connection prevents accidental repeat submission.
4. Retrieve each completed job's final-attempt log evidence and require exact
   S3 membership and metadata. All five inventories must pass before any
   snapshot refresh. These are new run-scoped inventories, not reused
   historical inventories.
5. Land immutable telemetry conditionally; re-plan append prefixes.
6. Refresh the five snapshots individually with the existing transactional
   snapshot loader. Recheck associated Airbyte job/log evidence and current
   S3 identities immediately before each refresh.
7. Load seven append datasets via existing incremental loaders.
8. Require zero unresolved snapshots, zero new unregistered append files
   and zero pending telemetry. Confirm Airbyte remains idle.
9. Run the existing incremental dbt controller and tests; advance validated
   transformation state only when the controller succeeds.
10. Recheck all 12 datasets and checkpoint. Only on success is the active
    master guard released with a completion receipt.

Expected final log:

    MASTER VALIDATED: all 12 registered datasets and transformation checkpoint reconciled.

The verified snapshot row counts from the previous static-data run are
150, 3472, 5, 240 and 662. These are regression evidence, not hardcoded inputs.
New runs must derive row counts and object keys from their own job evidence.
If the source sync creates new physical objects even when data is static,
the snapshot refresh/append controller may have real work to do.

## Failure and recovery

The live guard is local, outside Git:

    ~/.local/state/cdebite/master/active.json

Run-scoped prepared inventories and successful receipts are under:

    ~/.local/state/cdebite/master/runs/<sha256-of-run-id>/

Airbyte sync submission and job receipts remain in the original independent
state directory `~/.local/state/cdebite/airbyte-syncs/`.

A failed or interrupted live run retains its guard; do not delete it, clear
a sync task, re-trigger a new live run or manually overwrite S3 to bypass
the safeguards. First inspect the failed task log, Airbyte job and attempt
receipts, any Redshift statement IDs, inventory files and registry state.
After confirming outcomes, resume only the appropriate safe task or perform
explicit recovery under operator review. A failed sync with an uncertain
submission outcome must be reviewed in Airbyte. This is not an automatic
cross-system rollback: individual warehouse loads are transactional, but
the whole multi-system DAG is not a single atomic transaction.

The guard excludes competing master runs on this local machine. It does not
lock the legacy DAGs or external writers. Keep both old DAGs paused and all
external producers idle during evidence collection and COPY. Object HEAD
checks cannot pin the S3 object version consumed by Redshift.
The Airbyte non-public job-info endpoint is version-specific: if log format
changes or response evidence is truncated, the job fails closed and the
existing manual recovery workflow remains available.

The supplied checks use mock Airflow and cloud services. A real Airflow
parse, plan run and live integration run are still required.
