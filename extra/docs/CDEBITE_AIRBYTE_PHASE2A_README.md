# CDEBite phase 2A — Airbyte API orchestration

This patch adds a separate DAG, cdebite_airbyte_to_landing, without changing the
working cdebite_warehouse_landed_to_marts DAG, dbt models, uv.lock or Terraform.

The five connection IDs are from the actual local Airbyte discovery on
26 December 2026. All are active and manually scheduled. Expected stream modes
are intentionally checked against the existing warehouse contract, not silently
changed. The mode assertions still need live verification.

## Local installation and dry run

From the CDEBite repo (use the existing Airflow feature branch):

    unzip -n cdebite_airbyte_orchestration.zip
    uv run python checkers/check_airbyte_orchestration.py
    source airflow/scripts/local_env.sh

Keep Airflow standalone and Airbyte running. Use the Airbyte application
client ID and client secret already used for API discovery. If needed, obtain
them privately with abctl local credentials (do not paste its output anywhere).
The next command prompts with no terminal echo:

    python airflow/scripts/airbyte_api.py configure
    python airflow/scripts/airbyte_api.py plan

The credentials file is created exclusively with mode 0600 at
~/.config/cdebite/airbyte_api.json. It is not a repository file. Don't
commit this file, log credentials, paste them into a DAG or share them.
If the file already exists, the configure command refuses to overwrite it.
Use the plan command with existing credentials instead.

Expected final line: PLAN PASSED: all five connections match the expected
stream contract; no sync submitted.

If the command reports BLOCKED, inspect the actual modes printed above it.
Don't modify connection settings just to make the test pass. If a mismatch is
legitimate, review it with the loader contract first.

The API's public connection-detail payload must contain the selected stream
names and sync modes. In particular:
- Supabase: five incremental_append streams (order_items, orders, payments,
  restaurants, users), couriers full_refresh_overwrite.
- Each of the four Google Sheets connections: Sheet1 full_refresh_overwrite.
- All connections active and manual.
- No pending, queued, running or incomplete sync/reset jobs.

Destination IDs, namespace and prefix are printed for review; these are not
asserted because the verified destination configuration is not yet in this
patch. A mode match does not prove S3 file membership or correct S3 paths.

    airflow dags list-import-errors
    airflow dags list
    airflow dags unpause cdebite_airbyte_to_landing
    airflow dags trigger cdebite_airbyte_to_landing --conf '{"apply":false}'

Seven tasks should succeed if the API plan passes. There are no Airbyte sync
submissions, S3 mutations, Redshift queries or dbt builds in read-only mode.
The final task prints PLAN COMPLETE.

## Apply — only after reviewing the live configuration and agreeing to sync

Do not run yet on first installation. Full-refresh streams may replace S3 files.
Keep the warehouse DAG idle. Never run the two DAGs simultaneously or trigger
manual Airbyte syncs while this orchestration runs. Per-DAG max_active_runs
is not a distributed lock.

When the live stream modes, destination routing and source sync effects have
been accepted, trigger explicitly:

    airflow dags trigger cdebite_airbyte_to_landing --conf '{"apply":true}'

The five Airbyte sync jobs run serially. The API submits a sync (never resets)
and polls each exact returned job ID until it succeeds, fails or times out.
A failed job prevents all downstream tasks. No automatic write retries.
Application access tokens renew before expiry. Local per-run submission
receipts live in ~/.local/state/cdebite/airbyte-syncs, with job IDs logged
to Airflow. The receipt prevents clearing a task from re-submitting the same
run/connection. If submission or polling fails, inspect the Airbyte UI
before starting a new run. A polling timeout does not cancel a remote job.
Do not delete receipts to bypass the safeguard.

Successful job status only means Airbyte ingestion finished. It is not evidence
that all current snapshot objects represent a complete generation. After a live
sync, the next stage is to verify S3 object membership for the five snapshot
datasets and the immutable append registry, then refresh verified snapshots.
Only then should the existing warehouse DAG run in apply mode. Source S3
telemetry ingestion is not part of this patch. A parent end-to-end DAG, cloud
deployment/credentials and scheduling are subsequent steps.

## Tests

The checker verifies API behavior with mock responses and private local
receipts. It never contacts Airbyte or AWS. A real Airflow DAG import check
and local read-only/live run are required because this patch has not been
executed against your WSL Airbyte instance.

Official API reference:
- https://docs.airbyte.com/developers/api-documentation
- https://docs.airbyte.com/platform/using-airbyte/configuring-api-access
- https://reference.airbyte.com/reference/getconnection
- https://reference.airbyte.com/reference/createjob
- https://reference.airbyte.com/reference/getjob
- https://reference.airbyte.com/reference/listjobs
