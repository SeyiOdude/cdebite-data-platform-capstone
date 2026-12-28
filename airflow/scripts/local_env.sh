# Source from WSL: source airflow/scripts/local_env.sh
# Airflow's venv and mutable metadata stay OUTSIDE the CDEBite dbt repo.
CDEBITE_PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export CDEBITE_PROJECT_ROOT
export CDEBITE_AIRFLOW_DIR="${CDEBITE_AIRFLOW_DIR:-$HOME/.local/share/cdebite-airflow}"
export AIRFLOW_HOME="$CDEBITE_AIRFLOW_DIR/home"
export AIRFLOW_BIN="$CDEBITE_AIRFLOW_DIR/venv/bin/airflow"
export PATH="$(dirname "$AIRFLOW_BIN"):$PATH"
export AIRFLOW__CORE__DAGS_FOLDER="$CDEBITE_PROJECT_ROOT/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=4
export AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS=True
# Local development only: bind to loopback and avoid the common Airbyte/UI ports.
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8088
export AIRFLOW__API__BASE_URL=http://127.0.0.1:8088
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:8088/execution/
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
mkdir -p "$AIRFLOW_HOME"
