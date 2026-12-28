#!/usr/bin/env bash
# Install the pinned Airflow environment without modifying pyproject.toml or uv.lock.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/local_env.sh"
command -v uv >/dev/null || { echo "uv is required" >&2; exit 1; }
AIRFLOW_VERSION=3.4.1
VENV="$CDEBITE_AIRFLOW_DIR/venv"
if [[ ! -x "$VENV/bin/python" ]]; then
    uv venv --python 3.12 "$VENV"
fi
actual_python="$("$VENV/bin/python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
[[ "$actual_python" == "3.12" ]] || { echo "Expected Airflow Python 3.12; found $actual_python" >&2; exit 1; }
constraints="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"
uv pip install --python "$VENV/bin/python" "apache-airflow==$AIRFLOW_VERSION" --constraint "$constraints"
"$AIRFLOW_BIN" version
printf 'Airflow environment: %s\nMetadata: %s\n' "$VENV" "$AIRFLOW_HOME"
