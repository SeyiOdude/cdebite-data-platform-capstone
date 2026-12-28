# CDEBite container phase 1 — pipeline runtime

## Goal

Prove that the existing Python, Redshift SQL and dbt runtime can be built
from source and locked dependencies, independently of WSL's Python.
This additive patch targets main at fab4ef825. It changes no working
pipeline logic, DAGs, Terraform, credentials or lockfiles.

The image does not run Airflow itself or replace Airbyte. Do not trigger
a live job from this container: the existing dbt wrapper needs the local
SSM tunnel and loopback DNS, the Airbyte adapter uses localhost, and
durable run receipts and AWS profiles need deliberate deployment design.

## 1. Preflight

Run from the actual repository root in WSL:

    git status --short --branch
    git log -1 --oneline
    docker version
    uv --version

Review outstanding changes; never discard work. After confirming a clean
checkout and Docker Desktop WSL integration:

    git switch main
    git pull --ff-only
    git switch -c feat/container-runtime

Preview and extract this ZIP using the actual downloaded path:

    unzip -l /path/to/cdebite_container_phase1.zip
    unzip -n /path/to/cdebite_container_phase1.zip

The ZIP creates only docker/Dockerfile, docker/Dockerfile.dockerignore,
docker/smoke_test.py and this guide. Stop if files already exist and differ.

## 2. Build locally

Use the same uv version already demonstrated in WSL:

    UV_VERSION=$(uv --version | awk '{print $2}')
    docker build -f docker/Dockerfile \
      --build-arg UV_VERSION="$UV_VERSION" \
      --tag cdebite-runtime:dev .

A first build downloads images and packages. Later builds reuse cached
dependencies. Python 3.12, dbt-core 1.12.8 and dbt-redshift 1.11.2 match
the project. uv sync --locked refuses lockfile drift.
The Python and uv tags are not immutable digests; pin digests and scan
images in the release phase.

If build fails, preserve the first error. Do not change uv.lock or
remove controls to force success.

## 3. Completely offline smoke test

    docker run --rm --network none \
      --env AWS_EC2_METADATA_DISABLED=true \
      cdebite-runtime:dev

Expected final line:

    CDEBITE IMAGE SMOKE PASSED: no live cloud operations.

No AWS profiles, keys, Airbyte endpoint or database connectivity.
The real SQL runner parses and previews an existing SQL file without
--apply. The test checks versions, imports, paths, non-root execution
and credential/state exclusions. Packaging evidence is not a live test.

    docker image ls cdebite-runtime
    docker image inspect cdebite-runtime:dev --format '{{.Config.User}}'

Expected user: 10001:10001.

## 4. Next gate

Only after successful build/test, stage the four new files, inspect the
staged diff and commit on the feature branch, not main. Do NOT publish
this image to a public registry. The repo is private and contains
environment-specific account/connection identifiers and historical
load metadata even though credentials are excluded. We will configure a
private Docker Hub repository and review secret scanning before publishing.
No Docker Hub push or AWS deployment in this phase.

## Engineering decisions

- Separate runtime and Airflow environment avoids dependency conflicts.
- Editable installation preserves the root-relative path assumptions of
  the existing dbt wrapper and transformation controller.
- Explicit COPY paths and a Dockerfile-specific build-context allowlist
  exclude irrelevant artifacts. Not a replacement for a tracked-file review.
- Build as root, run as non-root. Code and dependencies stay root-owned;
  pre-create writable dbt target/log directories.
- No-network smoke test verifies the packaging boundary without AWS costs.
  Containerized live integration needs private Redshift connectivity,
  server-side Airbyte configuration and durable orchestration state.

Alternatives: an all-in-one image is simpler initially but couples Airflow
and pipeline dependencies. A separate job runtime, custom Airflow image,
or Kubernetes task workloads gives more isolation. We will assess this
after validating the base image.
