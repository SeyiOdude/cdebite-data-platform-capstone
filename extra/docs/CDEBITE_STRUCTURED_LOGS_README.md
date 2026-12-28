# Structured Airbyte log capability — preflight update

Prerequisites: the existing `feat/airflow-orchestration` branch, the
snapshot-evidence package and the unified preflight package. The temporary
compatibility test has passed on the installed Airbyte deployment for jobs 20–24.

From the repository root, inspect the package (it contains two replacements
and this README), then deliberately replace only those files:

    unzip -l cdebite_structured_log_preflight.zip
    unzip -o cdebite_structured_log_preflight.zip
    uv run python checkers/check_unified_preflight.py

Run the permanent, read-only API capability regression:

    RUN_ID='manual__REPLACE_WITH_YOUR_RUN_ID'
    uv run python airflow/scripts/probe_airbyte_log_api.py \
      --run-id "$RUN_ID" \
      --compare-inventory-dir "$HOME/cdebite-sync-evidence/inventories"

Expected: five API LOG VERIFIED and five INVENTORY MATCH lines,
followed by INVENTORY REGRESSION PASSED and LOG API CAPABILITY PASSED.
The inventory directory must contain the previously prepared local JSON files
for this exact run. No new sync, S3 write, Redshift query or refresh occurs.

The adapter preserves message text and event order. Failed earlier attempts
are not used. It requires the final replication job/attempt marker to agree
with the API response, a successful terminal summary, finalized keys and
complete committed stream record counts. The comparison checks identical job
and attempt IDs, row counts and exact file keys against the historical reviewed
inventory. Missing or ambiguous evidence fails closed. It does not independently
validate the completeness of arbitrary API responses or prove current S3
membership; the snapshot inventory builder still must verify current object
membership and metadata for each new run before any refresh.

The job-info endpoint remains version-specific; do not disable authentication.
If API shape or marker requirements fail, preserve the verified manual log
workflow. This patch does not modify existing DAGs, the warehouse loader or dbt.

Also finish the existing read-only telemetry preflight:

    uv run python -m cdebite.ingestion.telemetry_append

For these static datasets, expect skipped=62 and new=0. No --apply is needed.
Do not trigger a new master run before both preflights succeed.
