"""Smoke test the actual runtime without accessing Airbyte, AWS or Redshift."""
import ast
import importlib
import importlib.metadata
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path("/app")


def require(condition: bool, description: str) -> None:
    """Fail explicitly if a packaging invariant does not hold."""
    if not condition:
        raise RuntimeError(description)
    print(f"PASS: {description}", flush=True)


def main() -> None:
    # Prove we use the container's locked project virtual environment.
    require(sys.version_info[:2] == (3, 12), "Python 3.12")
    require(sys.prefix == str(ROOT / ".venv"), "Container virtual environment")
    require(os.getuid() != 0, "Non-root runtime")
    require(Path.cwd() == ROOT, "Working directory is /app")

    for name, expected in (("dbt-core", "1.12.8"), ("dbt-redshift", "1.11.2")):
        actual = importlib.metadata.version(name)
        require(actual == expected, f"{name} {actual} (expected {expected})")
    for name in ("boto3", "sqlparse"):
        actual = importlib.metadata.version(name)
        require(bool(actual), f"{name} {actual} installed")
    require(shutil.which("dbt") == "/app/.venv/bin/dbt", "dbt executable in venv")

    # Import real modules without invoking their live entry points.
    for module in (
        "cdebite.ingestion.telemetry",
        "cdebite.ingestion.telemetry_append",
        "cdebite.ingestion.validate_telemetry",
        "cdebite.warehouse.run_sql",
        "cdebite.warehouse.incremental",
        "cdebite.warehouse.snapshot",
        "cdebite.warehouse.run_dbt",
        "cdebite.warehouse.transform_incremental",
    ):
        importlib.import_module(module)
        print(f"PASS: import {module}", flush=True)

    from cdebite.warehouse import run_dbt, run_sql, transform_incremental

    require(run_dbt.DBT_DIR == ROOT / "dbt", "dbt wrapper resolves packaged project")
    require(transform_incremental.ROOT == ROOT, "Checkpoint controller resolves project")
    require((ROOT / "uv.lock").is_file(), "Locked dependencies present")
    require((ROOT / "dbt/dbt_project.yml").is_file(), "dbt project present")
    require((ROOT / "dbt/profiles.yml.example").is_file(), "Profile template packaged")

    # Parse orchestration helper source without running it.
    for filename in (
        "airbyte_api.py",
        "master_control.py",
        "probe_airbyte_log_api.py",
        "prepare_snapshot_inventories.py",
    ):
        script = ROOT / "airflow/scripts" / filename
        ast.parse(script.read_text(encoding="utf-8"))
        print(f"PASS: syntax {filename}", flush=True)

    # Credentials and local state must not have been packaged.
    for forbidden in (
        ROOT / "dbt/profiles.yml",
        ROOT / ".env",
        ROOT / ".git",
        Path.home() / ".aws",
        Path.home() / ".config/cdebite/airbyte_api.json",
        Path.home() / ".local/state/cdebite",
    ):
        require(not forbidden.exists(), f"Not present: {forbidden}")

    # Actual SQL runner: never pass --apply in this smoke test.
    sql_path = ROOT / "sql/redshift/orders/initial_load.sql"
    require(len(run_sql.read_sql(sql_path)) == 3, "Orders DDL/COPY parses into 3 statements")
    result = subprocess.run(
        [sys.executable, "-m", "cdebite.warehouse.run_sql", str(sql_path)],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    require("PREVIEW ONLY: no AWS calls or database changes." in result.stdout,
            "Actual SQL runner completed preview only")
    require("COPY raw_data.orders" in result.stdout, "Packaged order COPY found")
    print("CDEBITE IMAGE SMOKE PASSED: no live cloud operations.", flush=True)


if __name__ == "__main__":
    main()
