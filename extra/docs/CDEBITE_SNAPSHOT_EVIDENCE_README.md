# CDEBite snapshot evidence preparation

This is a read-only bridge between the validated Airbyte ingestion DAG and
the existing explicit snapshot refresh CLI. It does not modify the existing
DAGs, transformation code, state registry, S3 objects or Redshift data.

The five snapshots have one new current Parquet file each, but matching file
counts alone do not establish complete membership. The successful job must
identify exact output keys and committed stream rows. Previous attempts may
have written data before failing.

## Install and verify

From the repo root:

    unzip -n cdebite_snapshot_evidence.zip
    uv run python checkers/check_snapshot_inventory_evidence.py

Keep Airbyte and Airflow available, with the warehouse DAG paused. Do not run
other ingestion or warehouse jobs during review and until reconciliation is
complete.

## Export the actual job logs

The successful live Airflow run used this run ID (27 December 2026):

    RUN_ID='manual__REPLACE_WITH_YOUR_RUN_ID'

Use the local saved submission and success receipts to get each exact job ID:

    uv run python airflow/scripts/prepare_snapshot_inventories.py \
      --run-id "$RUN_ID" --list-jobs

At http://localhost:8000, select each Airbyte connection's job from this run
and export the full logs (all attempts). Put the files in this directory:

    mkdir -p "$HOME/cdebite-sync-evidence/logs"

Save them as:

- supabase.txt (job 20; existing downloaded log)
- courier_shifts_incentives.txt
- marketing_campaigns_promos.txt
- restaurant_commission_contracts.txt
- support_refunds_disputes.txt

Do not commit or share these raw logs publicly. Do not filter them to a few
lines; the complete final replication summary is needed.

## Prepare snapshot inventory candidates

    uv run python airflow/scripts/prepare_snapshot_inventories.py \
      --run-id "$RUN_ID" \
      --logs-dir "$HOME/cdebite-sync-evidence/logs" \
      --output-dir "$HOME/cdebite-sync-evidence/inventories"

The output directory must not already exist. The script:

1. Requires the success receipts for all five syncs in the named Airflow run.
2. Verifies the job ID and uses only its last completed replication attempt.
3. Collects the finalized Parquet object keys and committed row counts.
4. Re-runs the Airbyte read-only preflight (no active jobs, expected modes).
5. Checks the AWS profile identity and lists every current Parquet file
   under each expected destination prefix.
6. Requires exact equality with the final attempt's logged output keys.
7. Checks object identity with HEAD and the existing loader's validator.
8. Writes local candidate inventories only after all five checks pass.

The expected final output is REVIEW READY: 5 verified inventory candidates.
If any check fails, stop. A different connector log format is possible; the
parser deliberately fails closed. Review candidates before running the
existing snapshot CLI. The loader will enforce the expected count during
its transactional COPY. S3 producers must remain idle during review and COPY;
a metadata HEAD does not pin an object version.

The checker passes ten offline tests. The parser was also validated against
the supplied real Supabase job 20 log: the third attempt wrote exactly
raw/supabase/cde_capstone_project/couriers/example-part.parquet,
with 150 committed rows. The Google Sheets log parser and live S3 checks have
not been tested against this installation's actual logs yet.
