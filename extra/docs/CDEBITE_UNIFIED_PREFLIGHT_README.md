# Preflight for unified orchestration

Prerequisite: validated branch feat/airflow-orchestration, commit 120c16f.
This package adds two read-only-by-default checks and leaves both existing DAGs
unchanged. No new Airflow run is needed to validate them.

## 1. Install

    unzip -n cdebite_unified_preflight.zip
    uv run python checkers/check_unified_preflight.py

## 2. Validate programmatic job evidence on the installed Airbyte

Keep local Airbyte available (port 8000) and reuse the existing protected
application credentials and Airflow receipts. Do not trigger a fresh sync.

    RUN_ID='manual__REPLACE_WITH_YOUR_RUN_ID'
    uv run python airflow/scripts/probe_airbyte_log_api.py --run-id "$RUN_ID"

The script confirms jobs 20–24 via the already validated public API, then
probes the local configuration API's read-only job-info operation
POST /api/v1/jobs/get. This is a version-specific, non-public API capability
check. It is not assumed to be supported by Airbyte 2.6.1. No responses,
tokens, cookies or raw logs are printed. No redirect or proxy is permitted.

The result must pass the exact existing successful-attempt log parser
for each snapshot. If it returns 401, 403, 404, missing logs, truncated logs
or an unrecognized response, stop and report the message. Do not weaken
authentication or infer snapshot membership from timestamps. The public job
status endpoint alone is not sufficient to establish exact snapshot file
membership; the previously validated UI-log evidence path stays available.

## 3. Validate immutable telemetry landing

    uv run python -m cdebite.ingestion.telemetry_append

The two AWS profiles already used by the existing project are required.
The read-only plan checks both datasets before allowing any writes:
- Existing landed files must match source ETag, timestamp and size metadata.
- Source removals and changes to existing target keys block ingestion.
- Newly discovered files are identified without transferring them.
- The apply implementation uses a conditional source GET and conditional
  target create (IfNoneMatch="*"), never overwrite.

For the existing static datasets we expect skipped=62, new=0. Do not use
--apply in this preflight. The existing comprehensive telemetry validator
will remain available for comparing Parquet counts and file checksums.

The nine supplied tests use mock data. The job-log capability must be tested
against the actual local Airbyte deployment, and AWS checks against the
actual source and target buckets. Only then will the master DAG be wired.
No working DAG or dbt model is replaced by this package.

References:
https://docs.airbyte.com/developers/api-documentation
https://docs.airbyte.com/platform/operator-guides/browsing-output-logs
