"""Phase 2A: Airbyte to S3, deliberately separate from warehouse writes."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import subprocess
import sys

from airflow.sdk import dag, task, Param, get_current_context

CONNECTION_KEYS = (
    "supabase", "courier_shifts_incentives", "marketing_campaigns_promos",
    "restaurant_commission_contracts", "support_refunds_disputes",
)

def run_api(*arguments):
    root_value = os.environ.get("CDEBITE_PROJECT_ROOT")
    if not root_value:
        raise RuntimeError("Source airflow/scripts/local_env.sh before starting Airflow.")
    root = Path(root_value).resolve()
    script = root / "airflow/scripts/airbyte_api.py"
    if not script.is_file() or not (root / "uv.lock").is_file():
        raise RuntimeError("CDEBite project root or API script missing.")
    subprocess.run([sys.executable, "-u", str(script), *arguments], cwd=root, check=True)

def apply_requested():
    value = get_current_context()["params"]["apply"]
    if type(value) is not bool:
        raise RuntimeError("apply must be a boolean")
    return value

@dag(
    dag_id="cdebite_airbyte_to_landing",
    description="Read-only API preflight or five serial Airbyte syncs; snapshot review required",
    schedule=None,
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    params={"apply": Param(False, type="boolean",
                           description="False: inspect configuration only. True: trigger Airbyte writers.")},
    default_args={"retries": 0},
    tags=["cdebite", "airbyte", "phase2a"],
)
def airbyte_to_landing():
    @task(do_xcom_push=False)
    def validate_connections():
        run_api("plan")

    @task(do_xcom_push=False, retries=0, execution_timeout=timedelta(minutes=65))
    def sync_connection(key):
        if key not in CONNECTION_KEYS:
            raise RuntimeError("Unexpected connection")
        if not apply_requested():
            print(f"PLAN ONLY: no Airbyte sync submitted for {key}", flush=True)
            return
        run_id = get_current_context()["run_id"]
        run_api("sync", "--connection", key, "--run-id", run_id, "--apply")

    @task(do_xcom_push=False)
    def landing_handoff():
        if apply_requested():
            print("AIRBYTE INGESTION SUCCEEDED. Snapshot membership and append reconciliation must be reviewed before warehouse execution. No raw tables or dbt checkpoints changed by this DAG.", flush=True)
        else:
            print("PLAN COMPLETE. No source sync or warehouse write submitted.", flush=True)

    tail = validate_connections()
    for key in CONNECTION_KEYS:
        tail = tail >> sync_connection.override(task_id=f"sync_{key}")(key)
    tail >> landing_handoff()

cdebite_airbyte_to_landing = airbyte_to_landing()
