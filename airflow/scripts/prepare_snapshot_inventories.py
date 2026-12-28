"""Prepare reviewed snapshot candidates from completed Airbyte sync logs.

Reads local Airflow receipts, Airbyte log exports and target S3 metadata.
No AWS writes, Redshift statements or Airbyte sync submissions.
"""
import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

# Use the existing, already-validated loader's scope and metadata normalization.
CONNECTIONS = {
    "couriers": ("supabase", "couriers", "00000000-0000-4000-8000-000000000001"),
    "courier_shifts_incentives": ("courier_shifts_incentives", "Sheet1", "00000000-0000-4000-8000-000000000002"),
    "marketing_campaigns_promos": ("marketing_campaigns_promos", "Sheet1", "00000000-0000-4000-8000-000000000003"),
    "restaurant_commission_contracts": ("restaurant_commission_contracts", "Sheet1", "00000000-0000-4000-8000-000000000004"),
    "support_refunds_disputes": ("support_refunds_disputes", "Sheet1", "00000000-0000-4000-8000-000000000005"),
}
STATE = Path.home() / ".local/state/cdebite/airbyte-syncs"

def read_success(receipt_dir, connection, connection_id, run_id):
    """Tie this specific log export to the successful task in the intended DAG run."""
    submit = json.loads((receipt_dir / f"{connection}.submitted.json").read_text())
    job = json.loads((receipt_dir / f"{connection}.job.json").read_text())
    success = json.loads((receipt_dir / f"{connection}.success.json").read_text())
    job_id = job.get("job_id")
    if (submit.get("run_id") != run_id or submit.get("connection_id") != connection_id
            or submit.get("state") != "submission_attempted"
            or job.get("connection_id") != connection_id
            or type(job_id) is not int or job_id <= 0
            or success.get("job_id") != job_id or success.get("status") != "succeeded"):
        raise ValueError(f"{connection}: inconsistent submission/job/success receipts.")
    return job_id

def parse_snapshot_log(text, job_id, stream, prefix):
    """Use only the final successful replication attempt and its output objects."""
    # The Airbyte UI exports distinct attempts. Never accidentally accept files
    # from a prior failed attempt, even if they were committed to S3.
    starts = list(re.finditer(r"Starting replication worker\. job id: (\d+) attempt: (\d+)\b", text))
    if not starts or any(int(m.group(1)) != job_id for m in starts):
        raise ValueError("Missing or mismatched replication job ID.")
    last = starts[-1]
    attempt = int(last.group(2))
    if [int(m.group(2)) for m in starts] != sorted(set(int(m.group(2)) for m in starts)):
        raise ValueError("Replication attempts are duplicated or out of order.")
    final = text[last.end():]
    summaries = list(re.finditer(r"Sync summary:\s*(?=\{)", final))
    if len(summaries) != 1:
        raise ValueError("Final attempt must contain exactly one replication summary.")
    summary, _ = json.JSONDecoder().raw_decode(final[summaries[0].end():])
    if (summary.get("status") != "completed"
            or not re.search(r"Failures:\s*\[\s*\]", final)
            or "END REPLICATION" not in final
            or "Destination completed successfully and all streams were complete." not in final):
        raise ValueError("Final attempt is not conclusively successful.")
    # Match the actual final output log entry, not generation timestamps or
    # every object that happens to be present under an S3 prefix.
    output = set(re.findall(
        r"Loaded part \d+ \(isFinal=true\) completes ([A-Za-z0-9_./=\-]+\.parquet(?:-[0-9]+)?),", final))
    keys = sorted(key for key in output if key.startswith(prefix))
    if not keys or any(not key.endswith(".parquet") for key in keys):
        raise ValueError("Could not identify exact finalized Parquet output keys.")
    # Airbyte summary includes per-stream statistics. Sheet1 may use the
    # source namespace (null) or destination namespace; the exact output
    # prefix and the unique stream-name check independently bind membership.
    matches = [entry for entry in summary.get("streamStats", [])
               if entry.get("streamName") == stream]
    if len(matches) != 1:
        raise ValueError(f"Cannot identify unique successful statistics for {stream}.")
    stats = matches[0].get("stats") or {}
    emitted, committed = stats.get("recordsEmitted"), stats.get("recordsCommitted")
    if type(committed) is not int or committed <= 0 or emitted != committed:
        raise ValueError(f"{stream}: nonempty, fully committed row count required.")
    return attempt, keys, committed

def build_inventory(dataset, job_id, attempt, keys, rows, current):
    """Require equality with the entire current S3 Parquet membership."""
    if set(keys) != set(current):
        raise ValueError(f"{dataset}: current S3 keys do not exactly equal successful attempt output. "
                         f"Missing={sorted(set(keys)-set(current))}; extra={sorted(set(current)-set(keys))}")
    return {
        "dataset": dataset,
        "source_run_id": f"airbyte-job-{job_id}-attempt-{attempt+1}",
        "expected_rows": rows,
        "files": [{"key": file.key, "etag": file.etag, "size_bytes": file.size,
                   "last_modified": file.last_modified.isoformat()}
                  for file in (current[key] for key in keys)],
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, help="Exact successful Airflow live DAG run ID")
    parser.add_argument("--logs-dir", type=Path, help="Directory of five named Airbyte job log exports")
    parser.add_argument("--output-dir", type=Path, help="New local directory, outside Git")
    parser.add_argument("--list-jobs", action="store_true", help="Print job IDs from local receipts only")
    args = parser.parse_args()
    if not args.list_jobs and (args.logs_dir is None or args.output_dir is None):
        parser.error("--logs-dir and --output-dir are required unless using --list-jobs")
    try:
        receipt_dir = STATE / hashlib.sha256(args.run_id.encode()).hexdigest()
        if args.list_jobs:
            for _, (connection, _, connection_id) in CONNECTIONS.items():
                job_id = read_success(receipt_dir, connection, connection_id, args.run_id)
                print(f"{connection}: Airbyte job {job_id}; export as {connection}.txt")
            return 0
        import boto3
        from cdebite.warehouse import incremental, snapshot, run_sql
        # Read all local evidence first, before contacting AWS. A failure stops
        # the whole review; no partial inventories are supplied for apply.
        candidates = {}
        for dataset, (connection, stream, connection_id) in CONNECTIONS.items():
            job_id = read_success(receipt_dir, connection, connection_id, args.run_id)
            log = (args.logs_dir / f"{connection}.txt").read_text(encoding="utf-8-sig")
            attempt, keys, rows = parse_snapshot_log(log, job_id, stream, snapshot.DATASETS[dataset])
            candidates[dataset] = job_id, attempt, keys, rows
            print(f"LOG VERIFIED: {dataset} job={job_id} attempt={attempt+1} rows={rows} keys={len(keys)}", flush=True)

        # Use the same Airbyte client to refuse ongoing jobs and changed stream
        # contracts. This is strictly a GET-only preflight plus token issuance.
        import airbyte_api
        airbyte_api.plan(airbyte_api.Client(airbyte_api.read_credentials()))

        session = boto3.Session(profile_name=run_sql.AWS_PROFILE, region_name=run_sql.AWS_REGION)
        if session.client("sts").get_caller_identity()["Account"] != run_sql.EXPECTED_ACCOUNT:
            raise ValueError("Unexpected AWS account.")
        s3 = session.client("s3")
        documents = {}
        for dataset, (job_id, attempt, keys, rows) in candidates.items():
            prefix = snapshot.DATASETS[dataset]
            current = incremental.list_files(s3, prefix)
            document = build_inventory(dataset, job_id, attempt, keys, rows, current)
            # Reuse the real loader validation as well as our stricter equality.
            snapshot.validate_inventory(document, dataset, current)
            for key in keys:
                head = s3.head_object(Bucket=incremental.BUCKET, Key=key,
                                      ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT)
                if incremental.s3_file(key, head, head=True) != current[key]:
                    raise ValueError(f"Object changed during review: {key}")
            documents[dataset] = document
            print(f"S3 VERIFIED: {dataset} exact file membership matches successful job.", flush=True)

        # Do not overwrite existing approved inventories.
        args.output_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
        for dataset, document in documents.items():
            path = args.output_dir / f"{dataset}.json"
            with path.open("x", encoding="utf-8") as fp:
                json.dump(document, fp, indent=2)
                fp.write("\n")
        print(f"REVIEW READY: {len(documents)} verified inventory candidates in {args.output_dir}")
        print("No warehouse or S3 writes. Review and approve before snapshot refresh.")
    except Exception as exc:
        # User-controlled local logs are not printed wholesale.
        print(f"INVENTORY REVIEW BLOCKED: {exc}", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
