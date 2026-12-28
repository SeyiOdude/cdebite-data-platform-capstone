#!/usr/bin/env bash
# Reuse in local WSL and GitHub Actions. Build the candidate image first.
# This host script runs test containers, not live Airflow or warehouse jobs.
set -euo pipefail

if [[ $# -ne 1 || -z "$1" || "$1" == -* ]]; then
    echo "Usage: bash docker/run_ci_checks.sh <locally-built-image>" >&2
    exit 2
fi
image="$1"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Do not implicitly pull an image or execute an unknown registry tag.
docker image inspect "$image" >/dev/null

for directory in tests checkers airflow/dags; do
    [[ -d "$root/$directory" ]] || {
        echo "Required checkout directory missing: $directory" >&2
        exit 1
    }
done

# No cloud credentials, network, host socket or persistent runtime state.
# Failed commands propagate to the host and fail the GitHub Actions job.
common=(
    --rm
    --pull never
    --network none
    --cap-drop ALL
    --security-opt no-new-privileges=true
    --env AWS_EC2_METADATA_DISABLED=true
    --env DBT_SEND_ANONYMOUS_USAGE_STATS=false
)

printf '\n=== 1. Packaged runtime smoke test ===\n'
docker run "${common[@]}" "$image"

printf '\n=== 2. Unit, orchestration, fixture and dbt parse tests ===\n'
# Mount only tests and DAG definitions read-only; the image contains the
# actual runtime, SQL, dbt project, and application scripts under /app.
docker run "${common[@]}" \
    --mount "type=bind,source=$root/tests,target=/app/tests,readonly" \
    --mount "type=bind,source=$root/checkers,target=/app/checkers,readonly" \
    --mount "type=bind,source=$root/airflow/dags,target=/app/airflow/dags,readonly" \
    "$image" sh -eu -c '
        cd /app
        python -m unittest discover -s tests -v

        # Deliberate allowlist: other checkers may contact real AWS resources.
        for checker in \
            check_airbyte_orchestration.py \
            check_airflow_warehouse_dag.py \
            check_snapshot_inventory_evidence.py \
            check_unified_preflight.py \
            check_master_dag.py \
            check_finance_fixture.py \
            check_delivery_fixture.py \
            check_marketing_fixture.py \
            check_dimensional_fixture.py \
            check_incremental_fixture.py
        do
            printf "\n=== %s ===\n" "$checker"
            python "checkers/$checker"
        done

        # This particular fixture defaults to local project generation.
        # Omit its opt-in live execution flag; this is not a Redshift test.
        printf "\n=== Incremental dbt fixture preparation ===\n"
        python checkers/check_redshift_incremental_fixture.py

        # Parse the real dbt DAG without invoking the AWS-auth wrapper.
        # Values are deliberately fictitious; no Redshift connection is made,
        # and container networking remains disabled even if parsing changes.
        printf "\n=== dbt offline project parse ===\n"
        profile_dir=$(mktemp -d)
        trap "rm -rf \"$profile_dir\"" EXIT
        cp /app/dbt/profiles.yml.example "$profile_dir/profiles.yml"
        export DBT_REDSHIFT_HOST=127.0.0.1
        export DBT_REDSHIFT_PORT=1
        export DBT_REDSHIFT_USER=offline_ci
        export DBT_ENV_SECRET_REDSHIFT_PASSWORD=offline-ci-placeholder
        cd /app/dbt
        dbt parse --no-partial-parse --project-dir /app/dbt \
            --profiles-dir "$profile_dir" --target dev
        test -s /app/dbt/target/manifest.json
        printf "\nPASS: dbt manifest generated without warehouse access.\n"
    '

printf '\nCDEBITE CI PASSED: image, offline regression suite and dbt parse.\n'
