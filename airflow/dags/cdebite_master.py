"""CDEBite unified, manual, serial orchestration in the existing locked env.

No AWS/API calls at parse time. Plan by default; apply=true authorizes the
entire live pipeline, including refresh of automatically verified snapshots.
The two legacy DAGs remain independent and must be idle/paused during a run.
"""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re
import shutil
import subprocess

from airflow.sdk import dag, task, Param, get_current_context

CONNECTIONS = (
    "supabase", "courier_shifts_incentives", "marketing_campaigns_promos",
    "restaurant_commission_contracts", "support_refunds_disputes",
)
SNAPSHOTS = ("couriers", *CONNECTIONS[1:])
APPENDS = ("order_items", "orders", "payments", "restaurants", "users",
           "app_events", "driver_gps_pings")


def apply_requested():
    value = get_current_context()["params"]["apply"]
    if type(value) is not bool:
        raise RuntimeError("apply must be a boolean.")
    return value


def run_project(target, *args, script=False, capture=False):
    """Execute in the existing CDEBite uv environment, not Airflow's venv."""
    root_value = os.environ.get("CDEBITE_PROJECT_ROOT")
    if not root_value:
        raise RuntimeError("Source airflow/scripts/local_env.sh before starting Airflow.")
    root = Path(root_value).expanduser().resolve()
    if not (root/"uv.lock").is_file() or not (root/"dbt/dbt_project.yml").is_file():
        raise RuntimeError("CDEBITE_PROJECT_ROOT is not the validated repository.")
    uv = shutil.which("uv")
    if not uv:
        raise RuntimeError("uv is not available to the worker.")
    env = os.environ.copy()
    env.pop("VIRTUAL_ENV", None)
    env["UV_PROJECT_ENVIRONMENT"] = str(root/".venv")
    # Fixed module/script names and literal argv; never invoke a shell.
    invocation = [str(root/"airflow/scripts"/target)] if script else ["-m", target]
    command = [uv, "run", "--locked", "python", "-u", *invocation, *args]
    print("CDEBite command:", " ".join(command), flush=True)
    if capture:
        result = subprocess.run(command, cwd=root, env=env, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        print(result.stdout, flush=True)
        result.check_returncode()
        return result.stdout
    subprocess.run(command, cwd=root, env=env, check=True)


def control(operation, *args):
    if not apply_requested():
        raise RuntimeError("Master live control cannot be used in plan mode.")
    run_id = get_current_context()["run_id"]
    run_project("master_control.py", operation, "--run-id", run_id, "--apply",
                *args, script=True)


def write_guard():
    """Each write task must belong to the currently active live run."""
    control("assert-active")


def assert_append_reconciled(output):
    match = re.search(r"^SUMMARY: skipped=\d+ new=(\d+) loaded=0\s*$", output, re.M)
    if not match or int(match.group(1)) != 0:
        raise RuntimeError("Append landing is not fully reconciled.")


def assert_snapshot_reconciled(output):
    if not re.search(r"^SUMMARY: unchanged=5 review_required=0 refresh_ready=0 refreshed=0\s*$", output, re.M):
        raise RuntimeError("All five snapshots must be reconciled.")


def assert_telemetry_reconciled(output):
    if not re.search(r"^TELEMETRY PLAN ONLY: skipped=\d+ new=0 transferred=0\s*$", output, re.M):
        raise RuntimeError("Telemetry still has pending source files or unknown status.")


def assert_checkpoint(output):
    if "NO-OP: registered data and transformation code unchanged." not in output:
        raise RuntimeError("Transformation checkpoint does not cover current registered data/code.")


@dag(
    dag_id="cdebite_master",
    description="Verified sources to validated CDEBite marts; plan by default",
    schedule=None,
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    params={"apply": Param(False, type="boolean", description=
        "False: read-only preflight. True: sync sources, refresh verified snapshots, load, transform and validate.")},
    default_args={"retries": 0},
    tags=["cdebite", "master", "airbyte", "redshift", "dbt"],
)
def master():

    @task(do_xcom_push=False, retries=1, retry_delay=timedelta(minutes=1))
    def check_connection():
        run_project("cdebite.warehouse.run_dbt", "debug")

    @task(do_xcom_push=False)
    def validate_connections():
        run_project("airbyte_api.py", "plan", script=True)

    @task(do_xcom_push=False)
    def check_existing_landing():
        # Refuse unresolved snapshots before triggering new full-refresh jobs.
        # Existing unregistered append files may be legitimate; the loader
        # blocks missing/changed registered files itself.
        output = run_project("cdebite.warehouse.snapshot", "--dataset", "all", capture=True)
        assert_snapshot_reconciled(output)
        run_project("cdebite.warehouse.incremental", "--dataset", "all")

    @task(do_xcom_push=False)
    def plan_telemetry():
        run_project("cdebite.ingestion.telemetry_append")

    @task(do_xcom_push=False)
    def begin_live_run():
        if apply_requested():
            control("begin")
        else:
            print("PLAN ONLY: no live guard acquired.")

    @task(do_xcom_push=False, execution_timeout=timedelta(minutes=65))
    def sync_connection(connection):
        if connection not in CONNECTIONS:
            raise RuntimeError("Unexpected connection.")
        if not apply_requested():
            print(f"PLAN ONLY: no sync submitted for {connection}.")
            return
        write_guard()
        run_project("airbyte_api.py", "sync", "--connection", connection,
                    "--run-id", get_current_context()["run_id"], "--apply", script=True)

    @task(do_xcom_push=False)
    def prepare_snapshots():
        if apply_requested():
            control("prepare")
        else:
            print("PLAN ONLY: no new snapshot evidence generated without a live sync.")

    @task(do_xcom_push=False)
    def land_telemetry():
        if apply_requested():
            write_guard()
            run_project("cdebite.ingestion.telemetry_append", "--apply")
        else:
            print("PLAN ONLY: no telemetry files transferred.")

    @task(do_xcom_push=False)
    def plan_append():
        run_project("cdebite.warehouse.incremental", "--dataset", "all")

    @task(do_xcom_push=False)
    def refresh_snapshot(dataset):
        if dataset not in SNAPSHOTS:
            raise RuntimeError("Unexpected snapshot dataset.")
        if apply_requested():
            control("refresh", "--dataset", dataset)
        else:
            print(f"PLAN ONLY: no snapshot refreshed for {dataset}.")

    @task(do_xcom_push=False)
    def load_append(dataset):
        if dataset not in APPENDS:
            raise RuntimeError("Unexpected append dataset.")
        if apply_requested():
            write_guard()
            run_project("cdebite.warehouse.incremental", "--dataset", dataset, "--apply")
        else:
            print(f"PLAN ONLY: no append COPY submitted for {dataset}.")

    @task(do_xcom_push=False)
    def ensure_landing_reconciled():
        if not apply_requested():
            print("PLAN ONLY: no post-write reconciliation required.")
            return
        write_guard()
        run_project("airbyte_api.py", "plan", script=True)
        assert_telemetry_reconciled(run_project("cdebite.ingestion.telemetry_append", capture=True))
        assert_snapshot_reconciled(run_project("cdebite.warehouse.snapshot", "--dataset", "all", capture=True))
        assert_append_reconciled(run_project("cdebite.warehouse.incremental", "--dataset", "all", capture=True))

    @task(do_xcom_push=False)
    def transform():
        if apply_requested():
            write_guard()
            run_project("cdebite.warehouse.transform_incremental", "--apply", "--threads", "1")
        else:
            run_project("cdebite.warehouse.transform_incremental", "--threads", "1")

    @task(do_xcom_push=False)
    def verify_validated_state():
        if not apply_requested():
            print("MASTER PLAN COMPLETE: no source sync, S3 write, COPY or checkpoint update.")
            return
        write_guard()
        # Re-read landing and checkpoint after dbt; no external producers
        # may run while this master owns the live guard.
        assert_telemetry_reconciled(run_project("cdebite.ingestion.telemetry_append", capture=True))
        assert_snapshot_reconciled(run_project("cdebite.warehouse.snapshot", "--dataset", "all", capture=True))
        assert_append_reconciled(run_project("cdebite.warehouse.incremental", "--dataset", "all", capture=True))
        assert_checkpoint(run_project("cdebite.warehouse.transform_incremental", capture=True))
        run_project("airbyte_api.py", "plan", script=True)
        control("finish")
        print("MASTER VALIDATED: all 12 registered datasets and transformation checkpoint reconciled.")

    tail = (check_connection() >> validate_connections() >> check_existing_landing()
            >> plan_telemetry() >> begin_live_run())
    for connection in CONNECTIONS:
        tail = tail >> sync_connection.override(task_id=f"sync_{connection}")(connection)
    tail = tail >> prepare_snapshots() >> land_telemetry() >> plan_append()
    for dataset in SNAPSHOTS:
        tail = tail >> refresh_snapshot.override(task_id=f"refresh_{dataset}")(dataset)
    for dataset in APPENDS:
        tail = tail >> load_append.override(task_id=f"load_{dataset}")(dataset)
    tail >> ensure_landing_reconciled() >> transform() >> verify_validated_state()


cdebite_master = master()
