"""Run-scoped controls and automated snapshot evidence for the master DAG.

Uses the previously verified job-log adapter and warehouse snapshot loader.
Nothing in this module submits an Airbyte sync. Only refresh --apply can
submit a warehouse write, after exact evidence and run ownership checks.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sys

import airbyte_api
import prepare_snapshot_inventories as evidence
import probe_airbyte_log_api as logs

STATE = Path.home() / ".local/state/cdebite/master"


def run_key(run_id):
    """Never use arbitrary Airflow run IDs as filesystem path components."""
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("A nonempty master run ID is required.")
    return hashlib.sha256(run_id.encode()).hexdigest()


def run_dir(run_id, state=STATE):
    return state / "runs" / run_key(run_id)


def active_path(state=STATE):
    return state / "active.json"


def require_active(run_id, state=STATE):
    """A failed or interrupted run retains ownership until investigated."""
    path = active_path(state)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise RuntimeError("No valid active master-run guard. Inspect local state.") from None
    if payload != {"run_id": run_id, "apply": True}:
        raise RuntimeError("Another master run owns the live guard. Do not start new writers.")
    if (run_dir(run_id, state) / "completed.json").exists():
        raise RuntimeError("This master run already completed; do not replay its writes.")


def begin(run_id, state=STATE):
    """Atomically claim a single local master run before any data writes."""
    if (run_dir(run_id, state) / "completed.json").exists():
        raise RuntimeError("This master run already completed.")
    try:
        airbyte_api.write_new(active_path(state), {"run_id": run_id, "apply": True})
    except FileExistsError:
        raise RuntimeError("An unresolved live master-run guard exists. Review before proceeding.") from None
    print("MASTER LIVE GUARD ACQUIRED", flush=True)


def finish(run_id, state=STATE):
    """Called only after successful final reconciliation and checkpoint validation."""
    require_active(run_id, state)
    # Retain a completion receipt before releasing the guard. A crash between
    # these operations is deliberately conservative and requires review.
    airbyte_api.write_new(run_dir(run_id, state) / "completed.json",
                         {"run_id": run_id, "status": "validated"})
    active_path(state).unlink()
    print("MASTER LIVE GUARD RELEASED: validated", flush=True)


def target_s3():
    # Cloud imports are deferred so local guard and offline checks need no AWS.
    import boto3
    from cdebite.warehouse import incremental, snapshot, run_sql

    session = boto3.Session(profile_name=run_sql.AWS_PROFILE, region_name=run_sql.AWS_REGION)
    if session.client("sts").get_caller_identity()["Account"] != run_sql.EXPECTED_ACCOUNT:
        raise RuntimeError("Unexpected AWS target account.")
    return session.client("s3"), incremental, snapshot, run_sql


def check_current(s3, incremental, snapshot, run_sql, dataset, document):
    """Recheck full membership, exact object identities and positive row count."""
    current = incremental.list_files(s3, snapshot.DATASETS[dataset])
    approved, rows = snapshot.validate_inventory(document, dataset, current)
    if set(approved) != set(current):
        raise ValueError(f"{dataset}: current S3 membership differs from approved inventory.")
    for key, file in approved.items():
        head = s3.head_object(Bucket=incremental.BUCKET, Key=key,
                              ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT)
        if incremental.s3_file(key, head, head=True) != file:
            raise ValueError(f"{dataset}: object changed during identity validation.")
    return rows


def prepare(run_id, state=STATE):
    """Verify all five receipts/logs and current S3 membership before saving any.

    The live master run explicitly authorizes automatic refresh of complete
    verified inventories. Local inventory files are immutable, run-scoped and
    never sourced from timestamps or from failed replication attempts.
    """
    require_active(run_id, state)
    receipt_dir = evidence.STATE / run_key(run_id)
    client = airbyte_api.Client(airbyte_api.read_credentials())
    airbyte_api.plan(client)
    s3, incremental, snapshot, run_sql = target_s3()
    documents = {}
    for dataset, (connection, stream, connection_id) in evidence.CONNECTIONS.items():
        job_id = evidence.read_success(receipt_dir, connection, connection_id, run_id)
        text = logs.fetch_job_log(client, job_id, connection_id)
        prefix = snapshot.DATASETS[dataset]
        if prefix != logs.PREFIXES[dataset]:
            raise ValueError(f"{dataset}: log and warehouse prefixes disagree.")
        attempt, keys, rows = evidence.parse_snapshot_log(text, job_id, stream, prefix)
        current = incremental.list_files(s3, prefix)
        document = evidence.build_inventory(dataset, job_id, attempt, keys, rows, current)
        check_current(s3, incremental, snapshot, run_sql, dataset, document)
        documents[dataset] = document
        print(f"SNAPSHOT EVIDENCE VERIFIED: {dataset} job={job_id} attempt={attempt+1} "
              f"rows={rows} keys={len(keys)}", flush=True)

    # Do not permit any newly active Airbyte job or changed stream contract
    # during preparation. There must be no external writers during the run.
    airbyte_api.plan(client)
    directory = run_dir(run_id, state) / "inventories"
    if directory.exists():
        # A cleared preparation task may only reuse a complete identical set.
        expected = {f"{dataset}.json" for dataset in documents}
        if {path.name for path in directory.iterdir()} != expected:
            raise RuntimeError("Incomplete prior master inventory set; inspect before retrying.")
        for dataset, document in documents.items():
            if json.loads((directory / f"{dataset}.json").read_text()) != document:
                raise RuntimeError("Prior master inventory differs; refuse to overwrite.")
    else:
        directory.mkdir(parents=True, mode=0o700, exist_ok=False)
        for dataset, document in documents.items():
            airbyte_api.write_new(directory / f"{dataset}.json", document)
    print(f"MASTER EVIDENCE READY: {len(documents)} exact inventories in {directory}", flush=True)


def refresh(run_id, dataset, state=STATE):
    """Use the existing transactional snapshot CLI with the verified evidence."""
    require_active(run_id, state)
    if dataset not in evidence.CONNECTIONS:
        raise ValueError("Unknown snapshot dataset.")
    directory = run_dir(run_id, state) / "inventories"
    # No partial inventory set may authorize even the first refresh.
    if {p.name for p in directory.iterdir()} != {f"{d}.json" for d in evidence.CONNECTIONS}:
        raise RuntimeError("Complete run-scoped inventory set is required.")
    path = directory / f"{dataset}.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    connection, stream, connection_id = evidence.CONNECTIONS[dataset]
    job_id = evidence.read_success(evidence.STATE / run_key(run_id), connection, connection_id, run_id)

    client = airbyte_api.Client(airbyte_api.read_credentials())
    # Recheck the relevant Airbyte connection is idle and its evidence is
    # unchanged. Match exact job/attempt/rows/keys, not merely object counts.
    if airbyte_api.check_connection(client, connection) != connection_id:
        raise ValueError("Connection identity changed.")
    airbyte_api.no_active_jobs(client, connection_id)
    text = logs.fetch_job_log(client, job_id, connection_id)
    attempt, keys, rows = evidence.parse_snapshot_log(text, job_id, stream, logs.PREFIXES[dataset])
    logs.compare_inventory(path, dataset, job_id, attempt, keys, rows)

    s3, incremental, snapshot, run_sql = target_s3()
    if snapshot.DATASETS[dataset] != logs.PREFIXES[dataset]:
        raise ValueError("Snapshot prefix changed.")
    check_current(s3, incremental, snapshot, run_sql, dataset, document)
    # Existing loader checks the exact rows in its transaction, rechecks
    # object identities, writes its manifest and commits registry atomically.
    result = snapshot.main(["--dataset", dataset, "--inventory", str(path), "--apply"])
    if result != 0:
        raise RuntimeError(f"{dataset}: snapshot loader failed (exit={result}); inspect statement IDs.")
    print(f"MASTER SNAPSHOT RECONCILED: {dataset}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("begin", "assert-active", "finish", "prepare", "refresh"):
        sub = commands.add_parser(command)
        sub.add_argument("--run-id", required=True)
        # These commands are part of a live run, never a plan-mode operation.
        sub.add_argument("--apply", action="store_true", required=True)
        if command == "refresh":
            sub.add_argument("--dataset", required=True, choices=evidence.CONNECTIONS)
    args = parser.parse_args()
    try:
        if args.command == "begin":
            begin(args.run_id)
        elif args.command == "assert-active":
            require_active(args.run_id)
        elif args.command == "finish":
            finish(args.run_id)
        elif args.command == "prepare":
            prepare(args.run_id)
        else:
            refresh(args.run_id, args.dataset)
        return 0
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
        print(f"MASTER CONTROL BLOCKED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
