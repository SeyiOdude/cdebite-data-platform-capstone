"""Phase 1: orchestrate already-landed data into validated CDEBite marts.

The task processes use the existing locked CDEBite environment, not Airflow's
Python dependencies. No cloud calls or credential retrieval at DAG parse time.
"""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re
import shutil
import subprocess

from airflow.sdk import dag, task, Param, get_current_context

APPEND_DATASETS = (
    "order_items", "orders", "payments", "restaurants", "users",
    "app_events", "driver_gps_pings",
)


def project_root():
    """Resolve the explicitly configured repo at task execution time."""
    value = os.environ.get("CDEBITE_PROJECT_ROOT")
    if not value:
        raise RuntimeError("Set CDEBITE_PROJECT_ROOT to the actual repository path")
    root = Path(value).expanduser().resolve()
    if not (root / "uv.lock").is_file() or not (root / "dbt/dbt_project.yml").is_file():
        raise RuntimeError("CDEBITE_PROJECT_ROOT is not the CDEBite project")
    return root


def run_cli(module, *arguments, capture=False):
    """Fixed arguments only; stdout goes to Airflow logs, no shell injection."""
    uv = shutil.which("uv")
    if not uv:
        raise RuntimeError("uv must be installed and available to the task worker")
    root = project_root()
    # Explicitly use CDEBite's own venv, even if the Airflow worker inherits
    # VIRTUAL_ENV from the separate Airflow installation.
    env = os.environ.copy()
    env.pop("VIRTUAL_ENV", None)
    env["UV_PROJECT_ENVIRONMENT"] = str(root / ".venv")
    command = [uv, "run", "--locked", "python", "-u", "-m", module, *arguments]
    print("CDEBite command:", " ".join(command), flush=True)
    if capture:
        result = subprocess.run(command, cwd=root, env=env, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
        print(result.stdout, flush=True)
        result.check_returncode()
        return result.stdout
    subprocess.run(command, cwd=root, env=env, check=True)


def apply_requested():
    # Param is validated by Airflow. Explicitly require a real boolean.
    value = get_current_context()["params"]["apply"]
    if type(value) is not bool:
        raise RuntimeError("apply must be a boolean")
    return value


def assert_no_pending_append(output):
    # The real incremental loader emits SUMMARY: skipped=... new=... loaded=0.
    match = re.search(r"^SUMMARY: skipped=\d+ new=(\d+) loaded=0\s*$", output, re.M)
    if not match:
        raise RuntimeError("Could not validate the incremental planning summary")
    if int(match.group(1)):
        raise RuntimeError("New unregistered append files still exist; stop and review")


def assert_noop(output):
    if "NO-OP: registered data and transformation code unchanged." not in output:
        raise RuntimeError("Controller still has unvalidated changes; do not declare marts ready")


@dag(
    dag_id="cdebite_warehouse_landed_to_marts",
    description="Plan or process the 12 already-landed CDEBite datasets safely",
    schedule=None,
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    params={"apply": Param(False, type="boolean",
                           description="False: read-only plan. True: execute the warehouse pipeline.")},
    default_args={"retries": 0},
    tags=["cdebite", "redshift", "dbt", "phase1"],
)
def landed_to_marts():

    @task(retries=1, retry_delay=timedelta(minutes=1), do_xcom_push=False)
    def check_connection():
        # Existing wrapper enforces the expected AWS account, private endpoint,
        # TLS hostname and loopback SSM access. No dbt model is built by debug.
        run_cli("cdebite.warehouse.run_dbt", "debug")

    @task(retries=0, do_xcom_push=False)
    def check_snapshots():
        # The snapshot planner exits nonzero for REVIEW_REQUIRED; do not fake an
        # inventory or infer complete membership from the S3 object timestamps.
        run_cli("cdebite.warehouse.snapshot", "--dataset", "all")

    @task(retries=0, do_xcom_push=False)
    def plan_append():
        # All seven append prefixes are checked for new/missing/changed objects.
        run_cli("cdebite.warehouse.incremental", "--dataset", "all")

    @task(retries=0, do_xcom_push=False)
    def process_dataset(dataset):
        if dataset not in APPEND_DATASETS:
            raise RuntimeError("Unexpected append dataset")
        if not apply_requested():
            print(f"PLAN ONLY: no COPY submitted for {dataset}", flush=True)
            return
        # Existing loader re-reads the file registry for this one dataset and
        # logs transactional statement IDs. Deliberately no automatic write retry.
        run_cli("cdebite.warehouse.incremental", "--dataset", dataset, "--apply")

    @task(retries=0, do_xcom_push=False)
    def ensure_landing_reconciled():
        if not apply_requested():
            print("PLAN ONLY: no post-apply verification required", flush=True)
            return
        # Recheck file membership after loading; no writers may run concurrently.
        run_cli("cdebite.warehouse.snapshot", "--dataset", "all")
        output = run_cli("cdebite.warehouse.incremental", "--dataset", "all", capture=True)
        assert_no_pending_append(output)

    @task(retries=0, do_xcom_push=False)
    def transform():
        args = ["--threads", "1"]
        if apply_requested():
            args.insert(0, "--apply")
        run_cli("cdebite.warehouse.transform_incremental", *args)

    @task(retries=0, do_xcom_push=False)
    def verify_validated_state():
        if not apply_requested():
            print("PLAN COMPLETE: no business data or checkpoints were modified.", flush=True)
            return
        result = run_cli("cdebite.warehouse.transform_incremental", capture=True)
        assert_noop(result)
        print("WAREHOUSE VALIDATED: checkpoint covers the registered raw data and code.", flush=True)

    tail = check_connection() >> check_snapshots() >> plan_append()
    for dataset in APPEND_DATASETS:
        tail = tail >> process_dataset.override(task_id=f"load_{dataset}")(dataset)
    tail >> ensure_landing_reconciled() >> transform() >> verify_validated_state()


cdebite_warehouse_landed_to_marts = landed_to_marts()
