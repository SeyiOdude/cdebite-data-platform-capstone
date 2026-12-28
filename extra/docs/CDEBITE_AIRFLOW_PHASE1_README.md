# CDEBite Airflow phase 1: locally orchestrate landed data to marts

This stage deliberately does not trigger Airbyte or copy the source telemetry
files. Both data sources are already landed and validated. The first DAG checks
and processes them using the existing CLI programs. We will add upstream Airbyte
API jobs and late telemetry ingestion in the next step, after validating their
parameters and snapshot-inventory handoff. A later Docker deployment on AWS will
need worker identity and private Redshift networking (not a local SSM tunnel).

## Design

Manual trigger only, paused on creation, catchup disabled, one active run and
one active task. Default apply=false is read-only. No credentials in the DAG.
The task code invokes uv run --locked in the project's own .venv. Airflow has
a separate venv, so its dependencies do not change pyproject.toml or uv.lock
and do not needlessly trigger a complete dbt graph rebuild.

1. Existing dbt debug preflight: AWS account, private endpoint, SSM and connection.
2. Plan all five snapshots; halt on REVIEW_REQUIRED. No automatic snapshot refresh.
3. Plan all seven append datasets; halt on missing or changed previously loaded files.
4. In apply mode, run incremental loaders one by one (each rereads the registry).
5. Verify snapshot membership and no outstanding append files before dbt.
6. Execute the existing transformation controller (plan or apply).
7. In apply mode, confirm the controller returns NO-OP and mark the run validated.

Write tasks deliberately have zero automatic retries because a timeout can leave a
submitted Redshift Data API statement running. Inspect printed statement IDs
before resuming. Airflow can retry the read-only connectivity task once.
Pause other ingestion writers and do not run manual raw/dbt commands while this
DAG is running. One active DAG run is not a distributed lock.

## Install in WSL

Create or use a new feature branch based on the validated transformation commit.
Extract the ZIP from your project root. No existing code is overwritten.

    unzip -n cdebite_airflow_phase1.zip
    uv run python checkers/check_airflow_warehouse_dag.py
    bash airflow/scripts/install_local.sh

We pin Airflow 3.4.1 with the official Python 3.12 constraints. The database is
SQLite for the local learning/development stage only, as in the official standalone
quickstart. Production will use PostgreSQL metadata and a separate secure deployment.
There is no new AWS infrastructure in this step. Airbyte may be stopped/paused
while testing the landed-only DAG, which avoids resource contention and writes.
Do not delete Airbyte volumes or data.

## Start local Airflow

Use a terminal from the CDEBite root. Keep your working SSM tunnel open separately.

    source airflow/scripts/local_env.sh
    "$AIRFLOW_BIN" standalone

Airflow initializes the local metadata database and starts its components. Open
http://localhost:8088 in the browser. Use the locally printed standalone login
credentials; do not share or commit them. The standalone API binds to loopback.
If the port is occupied or WSL cannot forward it to the Windows browser, stop and
review the local port rather than publishing the service publicly.

In a separate WSL terminal, from the project root:

    source airflow/scripts/local_env.sh
    "$AIRFLOW_BIN" dags list-import-errors
    "$AIRFLOW_BIN" dags list

Wait for the DAG processor to find cdebite_warehouse_landed_to_marts. No import
errors should remain. Open the DAG graph in the UI and unpause it (there is no schedule).

## Run 1: read-only validation

Trigger the DAG with the default apply=false, or use:

    "$AIRFLOW_BIN" dags unpause cdebite_warehouse_landed_to_marts
    "$AIRFLOW_BIN" dags trigger cdebite_warehouse_landed_to_marts --conf '{"apply":false}'

In this mode no COPY, snapshot refresh, dbt build, or transformation checkpoint
writes occur. Metadata queries and dbt debug may still use small amounts of
warehouse compute. All 13 task nodes should succeed if the source registry is still
consistent. Inspect task logs. On REVIEW_REQUIRED stop and review complete snapshot
inventory rather than forcing a refresh.

## Run 2: explicit apply

Only after the plan succeeds, with sufficient compute allowance, and suspended
other writers:

    "$AIRFLOW_BIN" dags trigger cdebite_warehouse_landed_to_marts --conf '{"apply":true}'

Expect no new COPY or dbt work if all data and transformation code remain unchanged.
The final task requires a NO-OP from the controller. This validates the orchestration
of the existing registered state. It does not prove Airbyte triggers, source changes
or a fully automated end-to-end ingestion path yet.

## Stop and preserve local state

Ctrl+C in the standalone terminal shuts down the local development processes.
The persistent local Airflow home and logs remain in the separately configured
directory. Treat logs as potentially sensitive. Do not commit the local venv,
metadata DB, passwords or log files.

## Offline verification and evidence

The five supplied offline checks use a minimal decorator stub and verify dependency
edges, manual/serial configuration, boolean apply controls and validation guards.
These do not replace real Airflow import checks or the live plan/apply runs.
The DAG uses the public Airflow 3 SDK and invokes the actual repo CLI commands
confirmed in the validated feature branch.

Official references:
https://airflow.apache.org/docs/apache-airflow/3.4.1/start.html
https://airflow.apache.org/docs/apache-airflow/3.4.1/core-concepts/params.html
