"""Check whether the installed Airbyte exposes complete job evidence to Airflow.

The public API verifies job identity and success. The configuration API read
is a version-specific capability probe, not a documented public API contract.
No sync/reset is submitted, no raw logs or secrets are printed.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
from urllib.error import HTTPError, URLError
from urllib.request import Request

import airbyte_api
import prepare_snapshot_inventories as evidence

# Exact prefixes already validated in the warehouse snapshot loader.
PREFIXES = {
    "couriers": "raw/supabase/cde_capstone_project/couriers/",
    **{name: f"raw/google_sheets/{name}/Sheet1/"
       for name in evidence.CONNECTIONS if name != "couriers"},
}
MAX_RESPONSE = 32 * 1024 * 1024

def fetch_job_log(client, job_id, connection_id):
    """Try one local, read-only job-info RPC; never follow redirects."""
    details = client.get(f"/jobs/{job_id}")
    if (details.get("jobId") != job_id or details.get("connectionId") != connection_id
            or details.get("status") != "succeeded"):
        raise ValueError(f"Public job {job_id} is not the expected successful sync.")
    client.ensure_token()
    request = Request("http://localhost:8000/api/v1/jobs/get", method="POST",
                      headers={"Accept": "application/json", "Content-Type": "application/json",
                               "Authorization": "Bearer " + client.token},
                      data=json.dumps({"id": job_id}).encode())
    try:
        with client.opener.open(request, timeout=60) as response:
            raw = response.read(MAX_RESPONSE + 1)
    except HTTPError as exc:
        raise ValueError(f"Configuration API jobs/get returned HTTP {exc.code}; do not disable authentication.") from None
    except (URLError, OSError):
        raise ValueError("Configuration API jobs/get is unreachable.") from None
    if len(raw) > MAX_RESPONSE:
        raise ValueError("Job-info response exceeds bounded read size.")
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError("Configuration API did not return JSON.") from None
    return extract_log(data, job_id)

def extract_log(data, job_id):
    """Normalize only the final attempt's legacy lines or structured messages.

    Older failed attempts can be truncated; they are never needed for a
    successful snapshot. The replication marker must identify the final
    attempt, not an earlier attempt or a different job. The downstream
    evidence parser separately requires a complete successful summary
    and the exact finalized Parquet output keys.
    """
    if not isinstance(data, dict):
        raise ValueError("Unexpected job-info response type.")
    job = data.get("job")
    if not isinstance(job, dict) or job.get("id") != job_id or job.get("status") != "succeeded":
        raise ValueError(f"Configuration API job identity/status not verified; fields={sorted(data)}.")
    attempts = data.get("attempts")
    if not isinstance(attempts, list) or not attempts or not all(isinstance(entry, dict) for entry in attempts):
        raise ValueError("Job-info response contains no valid attempts.")

    # Airbyte's attempt numbers in replication logs are zero-based.
    # Require the start marker to agree with the final list position.
    expected_attempt = len(attempts) - 1
    entry = attempts[-1]
    metadata = entry.get("attempt")
    if isinstance(metadata, dict):
        # Check explicit metadata when supplied by the installed API.
        if "id" in metadata and (type(metadata["id"]) is not int or metadata["id"] != expected_attempt):
            raise ValueError("Final attempt metadata does not match its list position.")
        if "status" in metadata and metadata["status"] != "succeeded":
            raise ValueError("Final attempt metadata is not successful.")
    logs = entry.get("logs")
    if not isinstance(logs, dict):
        raise ValueError("No logs in final attempt.")
    lines = logs.get("logLines")
    if lines is None or lines == []:
        # Newer Airbyte deployments return structured events. Preserve
        # message text and original event order, including multiline JSON.
        events = logs.get("events")
        if not isinstance(events, list) or not events or not all(
            isinstance(event, dict) and isinstance(event.get("message"), str) for event in events
        ):
            raise ValueError("Final attempt has no valid structured log events.")
        lines = [event["message"] for event in events]
    if not isinstance(lines, list) or not lines or not all(isinstance(line, str) for line in lines):
        raise ValueError("Final attempt has no valid log text.")

    text = "\n".join(lines)
    starts = re.findall(r"Starting replication worker\. job id: (\d+) attempt: (\d+)\b", text)
    if starts != [(str(job_id), str(expected_attempt))]:
        raise ValueError("Final attempt log is missing its unique job/attempt start marker; it may be truncated.")
    return text


def compare_inventory(path, dataset, job_id, attempt, keys, rows):
    """Require exact agreement with the independent, reviewed local inventory.

    This comparison is a historical regression check and never authorizes an
    apply. A new run must still reconcile its current S3 membership/metadata.
    """
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
        files = document["files"]
        if not isinstance(files, list):
            raise ValueError
        previous_keys = [file["key"] for file in files]
        if not all(isinstance(key, str) for key in previous_keys):
            raise ValueError
        if (document["dataset"] != dataset
                or document["source_run_id"] != f"airbyte-job-{job_id}-attempt-{attempt+1}"
                or type(document["expected_rows"]) is not int
                or document["expected_rows"] != rows
                or len(previous_keys) != len(set(previous_keys))
                or set(previous_keys) != set(keys)):
            raise ValueError
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        raise ValueError(f"{dataset}: reviewed inventory does not exactly match API evidence.") from None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--compare-inventory-dir", type=Path,
                        help="Compare against the independent, previously reviewed JSON inventories.")
    args = parser.parse_args()
    try:
        # Use the receipts for the already-successful run; never create a job.
        receipt_dir = evidence.STATE / hashlib.sha256(args.run_id.encode()).hexdigest()
        client = airbyte_api.Client(airbyte_api.read_credentials())
        for dataset, (connection, stream, connection_id) in evidence.CONNECTIONS.items():
            job_id = evidence.read_success(receipt_dir, connection, connection_id, args.run_id)
            text = fetch_job_log(client, job_id, connection_id)
            attempt, keys, rows = evidence.parse_snapshot_log(text, job_id, stream, PREFIXES[dataset])
            print(f"API LOG VERIFIED: {dataset} job={job_id} attempt={attempt+1} rows={rows} keys={len(keys)}", flush=True)
            if args.compare_inventory_dir is not None:
                compare_inventory(args.compare_inventory_dir / f"{dataset}.json",
                                  dataset, job_id, attempt, keys, rows)
                print(f"INVENTORY MATCH: {dataset} exact job, attempt, rows and keys", flush=True)
        if args.compare_inventory_dir is not None:
            print("INVENTORY REGRESSION PASSED: all five reviewed inventories match.")
        print("LOG API CAPABILITY PASSED: all five previously successful jobs verified.")
    except (airbyte_api.Stop, ValueError) as exc:
        # Never echo arbitrary log content, credentials or response bodies.
        print(f"LOG API CAPABILITY BLOCKED: {exc}", file=sys.stderr)
        return 1
    except Exception:
        print("LOG API CAPABILITY BLOCKED: local receipt or response could not be processed.", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
