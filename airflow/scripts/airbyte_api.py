"""Local Airbyte public API orchestration; no third-party dependencies.

Read-only plan by default. A successful sync is not a snapshot inventory.
Credentials and submission receipts live outside the source repository.
"""
import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler

BASE = "http://localhost:8000/api/public/v1"
CONFIG = Path.home() / ".config/cdebite/airbyte_api.json"
STATE = Path.home() / ".local/state/cdebite/airbyte-syncs"
CONNECTIONS = {
    "supabase": ("00000000-0000-4000-8000-000000000001", "cdebite-supabase-to-s3",
                 {**dict.fromkeys(("order_items", "orders", "payments", "restaurants", "users"), "incremental_append"),
                  "couriers": "full_refresh_overwrite"}),
    "courier_shifts_incentives": ("00000000-0000-4000-8000-000000000002", "cdebite-gs-courier-shifts-incentives", {"Sheet1": "full_refresh_overwrite"}),
    "marketing_campaigns_promos": ("00000000-0000-4000-8000-000000000003", "cdebite-gs-marketing-campaigns-promos", {"Sheet1": "full_refresh_overwrite"}),
    "restaurant_commission_contracts": ("00000000-0000-4000-8000-000000000004", "cdebite-gs-restaurant-commission-contracts", {"Sheet1": "full_refresh_overwrite"}),
    "support_refunds_disputes": ("00000000-0000-4000-8000-000000000005", "cdebite-gs-support-refunds-disputes", {"Sheet1": "full_refresh_overwrite"}),
}
BLOCKING = {"pending", "queued", "running", "incomplete"}
FAILED = {"failed", "cancelled", "canceled"}

class Stop(RuntimeError):
    """Safe, redacted error message."""

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

def write_new(path, payload):
    """Exclusive creation prevents accidental reuse of an existing receipt."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(payload, stream)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())

def configure():
    if CONFIG.exists() or CONFIG.is_symlink():
        raise Stop("Credential file already exists; keep using it or rotate it privately.")
    if not sys.stdin.isatty():
        raise Stop("Run configure interactively in a local WSL terminal.")
    client_id = getpass.getpass("Airbyte application client ID (hidden): ").strip()
    client_secret = getpass.getpass("Airbyte application client secret (hidden): ").strip()
    if not client_id or not client_secret:
        raise Stop("Both application credentials are required.")
    write_new(CONFIG, {"client_id": client_id, "client_secret": client_secret})
    print(f"Saved protected local credentials: {CONFIG}", flush=True)

def read_credentials():
    try:
        fd = os.open(CONFIG, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        raise Stop("Cannot open private credentials; run configure first.") from None
    with os.fdopen(fd) as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise Stop("Credential file must be owned by this user and private (chmod 600).")
        data = json.load(stream)
    if not isinstance(data, dict) or not all(isinstance(data.get(k), str) and data[k] for k in ("client_id", "client_secret")):
        raise Stop("Credential file is incomplete.")
    return data

class Client:
    def __init__(self, credentials):
        self.credentials = credentials
        self.token = None
        self.expiry = 0
        # Never send the local bearer token through a proxy or redirect.
        self.opener = build_opener(ProxyHandler({}), NoRedirect())

    def request(self, method, path, payload=None, authenticated=True):
        headers = {"Accept": "application/json"}
        if authenticated:
            self.ensure_token()
            headers["Authorization"] = "Bearer " + self.token
        if payload is not None:
            headers["Content-Type"] = "application/json"
        req = Request(BASE + path, method=method, headers=headers,
                      data=None if payload is None else json.dumps(payload).encode())
        try:
            with self.opener.open(req, timeout=30) as response:
                value = json.load(response)
        except HTTPError as exc:
            # No response bodies or headers: they may include sensitive details.
            raise Stop(f"Airbyte {method} {path.split('?')[0]} returned HTTP {exc.code}.") from None
        except (URLError, TimeoutError, OSError, ValueError):
            raise Stop(f"Airbyte {method} {path.split('?')[0]} did not return a valid response.") from None
        if not isinstance(value, dict):
            raise Stop("Unexpected Airbyte response shape.")
        return value

    def ensure_token(self):
        if self.token and time.monotonic() < self.expiry:
            return
        response = self.request("POST", "/applications/token",
                                {**self.credentials, "grant-type": "client_credentials"},
                                authenticated=False)
        token, lifetime = response.get("access_token"), response.get("expires_in")
        if not isinstance(token, str) or not token or not isinstance(lifetime, (int, float)) or lifetime <= 0:
            raise Stop("Airbyte token response is missing a valid token or expiration.")
        self.token = token
        self.expiry = time.monotonic() + max(1, lifetime - min(60, lifetime / 2))

    def get(self, path):
        return self.request("GET", path)

    def post(self, path, payload):
        # In particular, never retry POST /jobs on ambiguous transport failure.
        return self.request("POST", path, payload)

def check_connection(client, key):
    """Compare actual stream configuration with the warehouse loading contract."""
    connection_id, expected_name, expected_streams = CONNECTIONS[key]
    value = client.get("/connections/" + connection_id)
    name = value.get("name")
    # Google Sheets names include the destination suffix shown in discovery.
    names = {expected_name}
    if key != "supabase":
        names.add(expected_name + " → cdebite-google-sheets-s3-parquet")
    if value.get("connectionId") != connection_id or name not in names:
        raise Stop(f"{key}: connection identity does not match the inventory.")
    schedule = value.get("schedule") or {}
    print(f"{key}: {connection_id} | {value.get('status')} | {schedule.get('scheduleType')}", flush=True)
    if value.get("status") != "active" or schedule.get("scheduleType") != "manual":
        raise Stop(f"{key}: expected active, manually scheduled connection.")
    print(json.dumps({field: value.get(field) for field in ("destinationId", "namespaceDefinition", "namespaceFormat", "prefix")}), flush=True)
    config = value.get("configurations") or {}
    streams = config.get("streams")
    if not isinstance(streams, list) or not streams:
        raise Stop(f"{key}: stream configuration is unavailable; verify it in Airbyte.")
    actual = {}
    for stream in streams:
        stream_name, mode = stream.get("name"), stream.get("syncMode")
        print(json.dumps({"stream": stream_name, "namespace": stream.get("namespace"),
                          "syncMode": mode, "cursorField": stream.get("cursorField")}), flush=True)
        if not isinstance(stream_name, str) or stream_name in actual:
            raise Stop(f"{key}: missing or ambiguous stream name.")
        actual[stream_name] = mode
    if actual != expected_streams:
        raise Stop(f"{key}: stream/mode contract mismatch. Expected: {json.dumps(expected_streams)}")
    return connection_id

def no_active_jobs(client, connection_id):
    """Don't submit while sync/reset work for this connection is in progress."""
    # Read all pages without relying on an enum filter: deployments differ
    # on whether "queued" is accepted as a filter value.
    for offset in range(0, 2000, 100):
        query = urlencode({"connectionId": connection_id, "limit": 100, "offset": offset})
        results = client.get("/jobs?" + query).get("data")
        if not isinstance(results, list):
            raise Stop("Airbyte job list response is incomplete.")
        for job in results:
            status = job.get("status")
            if status in BLOCKING:
                raise Stop(f"Unfinished Airbyte job ({status}) exists; inspect Airbyte first.")
            if status not in FAILED | {"succeeded"}:
                raise Stop("Unexpected status in Airbyte job list; inspect Airbyte first.")
        if len(results) < 100:
            return
    raise Stop("Job-history pagination limit reached; inspect Airbyte before submitting.")


def plan(client):
    errors = []
    for key in CONNECTIONS:
        try:
            connection_id = check_connection(client, key)
            no_active_jobs(client, connection_id)
        except Stop as exc:
            print(f"BLOCKED: {exc}", flush=True)
            errors.append(key)
    if errors:
        raise Stop("Plan blocked: " + ", ".join(errors))
    print("PLAN PASSED: all five connections match the expected stream contract; no sync submitted.", flush=True)

def sync(client, key, run_id, timeout=3600, poll=15, state=STATE):
    """One submission per run and connection; never auto-resubmit a cleared task."""
    connection_id = check_connection(client, key)
    no_active_jobs(client, connection_id)
    run_key = hashlib.sha256(run_id.encode()).hexdigest()
    receipt = state / run_key / (key + ".submitted.json")
    try:
        write_new(receipt, {"run_id": run_id, "connection_id": connection_id, "state": "submission_attempted"})
    except FileExistsError:
        raise Stop(f"Submission receipt already exists for {key}; inspect Airbyte and {receipt.parent} before a new run.") from None
    print(f"Submission receipt: {receipt}", flush=True)
    try:
        response = client.post("/jobs", {"connectionId": connection_id, "jobType": "sync"})
    except Stop as exc:
        raise Stop(f"Submission outcome uncertain: {exc} Check recent Airbyte jobs; do not clear/retry.") from None
    job_id = response.get("jobId")
    if type(job_id) is not int or job_id <= 0:
        raise Stop("Airbyte may have submitted a job but did not return a valid jobId. Review manually.")
    # The immutable marker above also protects against a crash before this receipt.
    write_new(receipt.with_name(key + ".job.json"), {"job_id": job_id, "connection_id": connection_id})
    print(f"AIRBYTE JOB: {key} job_id={job_id}", flush=True)
    deadline = time.monotonic() + timeout
    while True:
        value = client.get(f"/jobs/{job_id}")
        if value.get("jobId") != job_id or value.get("connectionId") != connection_id:
            raise Stop(f"Job {job_id}: response identity mismatch.")
        status = value.get("status")
        print(f"job_id={job_id} status={status}", flush=True)
        if status == "succeeded":
            write_new(receipt.with_name(key + ".success.json"), {"job_id": job_id, "status": status})
            print(f"AIRBYTE SUCCEEDED: {key} job_id={job_id}", flush=True)
            return
        if status in FAILED:
            raise Stop(f"Airbyte job {job_id} ended as {status}; downstream must not proceed.")
        if status not in BLOCKING:
            raise Stop(f"Airbyte job {job_id} returned unrecognized status; inspect job in Airbyte.")
        if time.monotonic() >= deadline:
            raise Stop(f"Airbyte job {job_id} polling timed out; it may still be running. Inspect before retry.")
        time.sleep(min(poll, max(0, deadline - time.monotonic())))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("configure")
    sub.add_parser("plan")
    apply = sub.add_parser("sync")
    apply.add_argument("--connection", required=True, choices=CONNECTIONS)
    apply.add_argument("--run-id", required=True)
    apply.add_argument("--apply", action="store_true", required=True)
    args = parser.parse_args()
    try:
        if args.command == "configure":
            configure()
            return
        client = Client(read_credentials())
        if args.command == "plan":
            plan(client)
        else:
            sync(client, args.connection, args.run_id)
    except Stop as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
    except (OSError, ValueError, TypeError, AttributeError):
        # Do not include arbitrary API responses or credential-file content.
        print("ERROR: local file or response format problem; inspect the local run.", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
