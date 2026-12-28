# CDEBite CI phase 1 — offline continuous integration

## Purpose

The current platform has a validated, containerised runtime at commit
70776a250631 on feat/container-runtime, and a private Docker Hub release.
CI ensures every proposed change can build the image and pass repeatable
checks before it is accepted. This phase intentionally does not implement
continuous delivery, cloud deployment, scheduling or live data runs.

The three new files are additive. No existing DAG, SQL, Python runtime
module, Terraform infrastructure, pyproject.toml or uv.lock is modified.

## 1. Install into the current feature branch

From the actual repository root in WSL, check that you have a clean checkout:

    git status --short --branch
    git log -1 --oneline

Remain on feat/container-runtime so the Docker files are available and its
PR to main will contain both the runtime and its CI gate. If the current
branch or tracked files differ, review the changes before proceeding.

Preview and extract the ZIP using the downloaded file's actual path:

    unzip -l /path/to/cdebite_ci_phase1.zip
    unzip -n /path/to/cdebite_ci_phase1.zip

Files added:
- .github/workflows/ci.yml
- docker/run_ci_checks.sh
- extra/docs/CDEBITE_CI_PHASE1_README.md

## 2. Test locally, precisely as CI will

Build from your reviewed checkout with the validated uv version:

    docker build -f docker/Dockerfile \
      --build-arg UV_VERSION=0.12.17 \
      --tag cdebite-runtime:ci .

Execute the new host script, which runs the image's offline checks:

    bash docker/run_ci_checks.sh cdebite-runtime:ci

Expected final line:

    CDEBITE CI PASSED: image, offline regression suite and dbt parse.

The script fails on the first failed test or command. The container
network is disabled, no credentials are mounted, and the test, checker
and DAG directories are read-only mounts. A real AWS connection is not
possible via this test container. The initial Docker image build does
need internet access to pull public base images and locked dependencies.

The suite intentionally lists the offline checkers rather than running
all files in checkers/, some of which are intended for production or live
Redshift QA. The incremental Redshift fixture is preparation-only with no
opt-in live flag. dbt parse uses a temporary dummy profile and produces a
manifest, not warehouse relations. SQLite tests and dbt parse do not prove
Redshift SQL execution or live Airflow DAG parsing. They complement the
existing reviewed live integration evidence.

## 3. Push the reviewed changes and open a pull request

    git add .github/workflows/ci.yml docker/run_ci_checks.sh \
      extra/docs/CDEBITE_CI_PHASE1_README.md
    git diff --cached --check
    git diff --cached --stat
    git commit -m "add isolated offline continuous integration checks"
    git push origin feat/container-runtime

On GitHub, create a PR with base main and compare feat/container-runtime.
If one already exists, use it instead. Do not merge until the Actions
check named Offline runtime validation passes. If it fails, inspect the
failed step's log, reproduce locally and fix the underlying problem.
A push to main after merge automatically revalidates the merged commit.

The workflow only runs on PRs to main, pushes to main and manual dispatch
(once the workflow is present on the default branch). Feature-branch
pushes without a PR do not trigger it, avoiding redundant builds.

## 4. Security and operational boundaries

- Read-only GitHub token; actions/checkout pinned to a verified upstream
  commit and checkout credentials not persisted.
- No AWS secrets, Docker Hub push token, registry login, or live DAG runs.
- Tests use network isolation; image build downloads locked packages and
  public base images. Never inject a secret into the build context.
- No artifacts containing real records, credentials or raw logs uploaded.
- 30-minute job timeout; a newer run cancels a superseded validation.
- GitHub-hosted private-repository Actions usage can consume included
  minutes or incur charges; review account usage/budget in GitHub settings.
  This phase does not incur Redshift compute charges.

After CI passes, optionally configure the repository's branch protection
or ruleset to require Offline runtime validation (if your plan supports
it). Do not weaken repository visibility to obtain a protection feature.

## 5. Subsequent CD phase

Publish an image only for a reviewed source revision and only after CI.
Use a separate workflow with Docker Hub push credentials stored in
GitHub secrets, and a commit-based tag plus recorded registry digest.
Do not pass registry credentials to PR tests or publish feature-branch
images automatically. No AWS infrastructure or deployment is necessary
for the static-data capstone. The existing manual image remains valid
and is unaffected by CI.

Terraform validation and real Airflow parse/integration testing can be
added as separate gates. Do not run terraform apply or dbt build in
ordinary PR CI against the live warehouse.
