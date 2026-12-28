# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f docker/Dockerfile ...
# Set UV_VERSION to the exact uv version validated in WSL.
ARG UV_VERSION=0.13.15
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv_binary
FROM python:3.12-slim-bookworm

# Use the image's Python; copy wheels rather than linking to build cache.
ENV UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
COPY --from=uv_binary /uv /uvx /usr/local/bin/
WORKDIR /app

# Cache dependencies independently of project source changes.
# --locked fails if pyproject.toml and uv.lock disagree.
COPY pyproject.toml uv.lock .python-version README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project

# Editable install is intentional: the existing dbt and transformation
# wrappers resolve project-relative paths from their source file location.
COPY src/ ./src/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev

# Package application artifacts, not local services, infrastructure state,
# data or secrets.
COPY sql/redshift/ ./sql/redshift/
COPY dbt/dbt_project.yml dbt/profiles.yml.example ./dbt/
COPY dbt/models/ ./dbt/models/
COPY dbt/tests/ ./dbt/tests/
COPY airflow/scripts/airbyte_api.py airflow/scripts/master_control.py \
    airflow/scripts/probe_airbyte_log_api.py \
    airflow/scripts/prepare_snapshot_inventories.py ./airflow/scripts/
COPY docker/smoke_test.py ./docker/smoke_test.py

# Code and dependencies stay root-owned. Create writable dbt output dirs;
# run the workload under a dedicated non-root UID.
RUN groupadd --gid 10001 cdebite \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin cdebite \
    && mkdir -p /app/dbt/target /app/dbt/logs \
    && chown -R cdebite:cdebite /app/dbt/target /app/dbt/logs

ENV PATH="/app/.venv/bin:${PATH}" \
    HOME=/home/cdebite
USER 10001:10001

# The default command is offline validation, never a live pipeline run.
CMD ["python", "docker/smoke_test.py"]
