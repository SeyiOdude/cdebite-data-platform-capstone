# Reproducing CDEBite

This is the consolidated guide for the submitted implementation. The earlier phase notes in this folder are useful engineering history; do not follow their old patch-install commands against this complete checkout.

## Pick a reproduction path

- **Assessors/offline:** use the Docker regression suite below. All input rows for the fixtures are synthetic, no account access is required, and the project manifest can be generated without a warehouse.
- **Full implementation:** use an isolated private working copy and your own authorised source access and target account. The capstone datasets and installation credentials are not distributed. You need equivalent input schemas, and results will match the historical baseline only if the input snapshot matches. This is deliberately not a one-click cloud deployment.
- **Original private installation:** do not replace any registry or infrastructure settings with this public edition; the original repository remains the working implementation.

## 0. Prerequisites

- A Linux/WSL shell, Git, Docker with BuildKit, Python 3.12, uv (validated version 0.12.17), AWS CLI v2 and the Session Manager plugin for WSL, Terraform (the checked-in constraint is >=1.15.0, <2.0.0).
- For the full path only: two separate AWS identities/profiles, source S3 read permission, target Terraform/IAM/S3/Redshift permissions, read-only Supabase PostgreSQL access, access to the four Sheets through an appropriately shared Google service account, Airbyte local (the original job API compatibility was validated against the installed 2.6.1 deployment), and sufficient Docker/WSL resources. Keep cloud resources private; budget before provisioning.
- Redshift uses the target region `eu-north-1`, source S3 `eu-central-1`. Change all related settings consistently in a separate private clone if your approved regions differ.
- The checked-in lock file is authoritative. Do not use broad dependency upgrades to fix reproduction failures.

## 1. Run the credential-free checks

From the repository root:

```bash
uv sync --locked
docker build -f docker/Dockerfile --build-arg UV_VERSION=0.12.17 --tag cdebite-runtime:ci .
bash docker/run_ci_checks.sh cdebite-runtime:ci
```

The Docker build installs locked dependencies and copies the actual SQL and dbt project. The runner mounts only tests/checkers/DAGs read-only, disables networking, runs the smoke and regression suite, prepares the incremental fixture locally (no `--apply`), and parses dbt with a dummy profile. The real source records, Terraform state, Airbyte metadata, passwords and AWS profiles are not prerequisites. `dbt parse` validates project structure; it is not a Redshift SQL execution test.

For narrower local checks (after `uv sync --locked`):

```bash
uv run --locked python -m unittest discover -s tests -v
uv run --locked python checkers/check_finance_fixture.py
uv run --locked python checkers/check_delivery_fixture.py
uv run --locked python checkers/check_marketing_fixture.py
uv run --locked python checkers/check_dimensional_fixture.py
uv run --locked python checkers/check_incremental_fixture.py
uv run --locked python checkers/check_redshift_incremental_fixture.py
```

Success is a clean test status and the CI runner's final PASS line. No connection should be made to real AWS by the offline Docker suite. GitHub Actions runs the same Docker procedure on PRs to main and pushes to main; no secrets or CD workflow are necessary. On the original project the two Actions runs passed; re-run after importing the public snapshot because its configuration is redacted.

## 2. Set up private environment configuration (full path only)

The public copy intentionally replaces environment identifiers. Edit them in a **private** working copy, not the public repository. Never substitute secret keys in source code. The placeholder values are not working credentials or target resources.

| Placeholder / contract | What to supply |
|---|---|
| `000000000000` | Your target AWS account number; replace consistently in Python, Terraform provider/backend and bucket names, shell scripts and SQL. |
| `000000000001` | Your authorised telemetry source account number. |
| `replace-with-authorised-telemetry-bucket` | Your authorised source bucket; adjust source root `cdebite/` if needed. |
| Connection UUIDs `00000000-0000-4000-8000-000000000001` through `...0005` | Actual IDs of the new Supabase, courier shifts, marketing, restaurant contracts and support connections, in that order. Match both `airflow/scripts/airbyte_api.py` and `airflow/scripts/prepare_snapshot_inventories.py`. |
| Named AWS profiles | `default` (source) and `cdebite-target` (target) are current implementation defaults. Use separately authorised credentials. |
| Warehouse naming | `cdebite-dev-workgroup`, database `cdebite`, dbt target `dev`. Change all dependent settings together if renamed. |
| Airbyte API | `http://localhost:8000/api/public/v1`; use the application credentials configured outside Git. |
| Schema + prefixes | Source PostgreSQL schema `cde_capstone_project`; the destination must match the COPY, loader and inventory prefixes, below. |

Find placeholder occurrences in the private copy:

```bash
git grep -l -e '000000000000' -e '000000000001' \
  -e 'replace-with-authorised-telemetry-bucket' -e '00000000-0000-4000-8000-00000000000'
```

The documentation deliberately retains example values. Replace executable configuration literals, not test fixture values or docs indiscriminately. For the source and target profiles use your approved AWS credential method (prefer SSO/roles; no keys in shell history or Git). Validate them privately:

```bash
aws sts get-caller-identity --profile default
aws sts get-caller-identity --profile cdebite-target
```

Confirm each account and region matches the configuration. The code guard must not be disabled to get a test to pass. Keep `AWS_PROFILE=cdebite-target` for Terraform operations. A different account/region may require changes to resource sizes, availability-zone IDs or quota settings; review the plan and service availability.

## 3. Terraform the target infrastructure

The state bootstrap creates an encrypted, versioned, private state bucket. The environment uses remote S3 state with lockfile locking. The hard-coded backend configuration must refer to the new target account and a globally unique bucket name. Never initialise a new workspace against the original installation state.

For a genuinely new account where the state bucket does not exist yet, temporarily disable only the bootstrap backend configuration in the private working copy, create the state bucket with local state, restore the backend configuration and migrate that state into the bucket. One possible sequence from the repo root:

```bash
export AWS_PROFILE=cdebite-target AWS_REGION=eu-north-1
# New installation only; do not run against an existing state or bucket.
mv terraform/bootstrap/backend.tf terraform/bootstrap/backend.tf.disabled
terraform -chdir=terraform/bootstrap init
terraform -chdir=terraform/bootstrap plan
# Review; only apply in your approved target account/budget.
terraform -chdir=terraform/bootstrap apply
mv terraform/bootstrap/backend.tf.disabled terraform/bootstrap/backend.tf
terraform -chdir=terraform/bootstrap init -migrate-state
terraform -chdir=terraform/environments/dev init
terraform -chdir=terraform/environments/dev plan
# Review the actual plan, IAM changes, costs and limits first.
terraform -chdir=terraform/environments/dev apply
terraform -chdir=terraform/environments/dev output
```

If a command fails, stop and inspect current state; do not delete state or rerun blindly. Restore the renamed file if bootstrapping is interrupted. Existing approved state/buckets should be imported/migrated under operator review rather than recreated. Avoid `terraform destroy` as a cleanup shortcut: data/state buckets intentionally have destruction protection.

Implemented resources:
- VPC `10.20.0.0/16` and private subnets `10.20.10.0/24`, `10.20.20.0/24`, `10.20.30.0/24`.
- Versioned encrypted data lake, public access blocked, bucket-owner-enforced object ownership, insecure transport denied. State bucket has separate policy.
- Redshift namespace, private workgroup, managed admin password, required SSL, 4 base and 8 max RPU configuration; daily deactivation at 4 RPU-hours and monthly metric at 20 RPU-hours in code. Confirm existing usage limits and costs before applying; do not raise limits just to pass a test.
- Scoped COPY role (read raw/manifests) and Airbyte IAM user (write/delete in the two authorised landing prefixes only).
- Optional development SSM EC2 bridge in `10.20.40.0/24`; public outbound HTTPS, no inbound ports and only the bridge security group allowed to reach the private warehouse on 5439. It does not host Airbyte or Airflow.

Set up an appropriately restricted database principal for schema/build access; the IAM identity used by dbt needs `GetCredentials` and the returned DB principal needs the corresponding SQL grants. The exact grants depend on your IAM/database user; do not grant administrator access as a troubleshooting shortcut. Provisioning the namespace alone does not configure all users or source connections.

## 4. Configure source ingestion

Install/run Airbyte locally using the supported abctl installation for your chosen version; expose the UI only locally (port 8000). Airbyte installation and source connection creation are outside Terraform in this implementation. Check compatibility with the pinned project's API response format before live use. Do not share connector credentials or logs.

- Supabase: PostgreSQL source, TLS enabled; give a read-only account SELECT on the six approved tables. Verify source access before configuring syncs.
- Google Sheets: four connectors with the four authorised spreadsheets shared to the service account's email; each uses `Sheet1`. Store service-account JSON outside the repo; only give necessary Drive/Sheets read access.
- S3 destination: target bucket, Parquet output format; use the dedicated Airbyte destination identity and approved credentials. The exact destination namespace and prefix mapping must produce:
  - `raw/supabase/cde_capstone_project/<dataset>/` for orders, order_items, payments, restaurants, users, couriers.
  - `raw/google_sheets/<dataset>/Sheet1/` for the four sheet datasets.
- One Supabase connection: `order_items`, `orders`, `payments`, `restaurants`, `users` incremental append (appropriate available cursor/updated timestamp), `couriers` full-refresh overwrite. Four sheet connections each full-refresh overwrite. All manual. Review initial cursor state; a new connection needs an initial complete landing. Ensure Airbyte metadata columns and Parquet column order match the checked-in SQL. Do not switch modes casually or reset a live stream.
- Record the five new connection IDs privately in the two API files. Configure credentials:

```bash
uv run --locked python airflow/scripts/airbyte_api.py configure
uv run --locked python airflow/scripts/airbyte_api.py plan
```

The configuration command prompts for the Airbyte application client ID and secret, stored outside Git as a mode 0600 file. If configured already, retain or rotate it privately. The plan requires all five connections active and manually scheduled, stream contracts matched and no unfinished jobs. Trigger an initial complete Airbyte sync only in your fresh environment, await confirmed completion, and inspect S3 namespaces. Keep producers idle before initial COPY and registry verification.

## 5. Land source telemetry

```bash
uv run --locked python -m cdebite.ingestion.telemetry
# After reviewing the intended objects and target, fresh initial landing only:
uv run --locked python -m cdebite.ingestion.telemetry --apply
uv run --locked python -m cdebite.ingestion.validate_telemetry
uv run --locked python checkers/inspect_all_parquet.py
```

The initial script copies authorised `cdebite/app_events/` and `cdebite/driver_gps_pings/` preserving partition paths under `raw/telemetry/`; it checks account identity, file metadata and checksums. The ongoing master uses the stricter `telemetry_append` path, which refuses source removals or modified existing keys and conditionally creates new objects. Review the schema report and counts. Preserve source/target files unchanged while registering the initial snapshot.

## 6. Load the raw warehouse (new empty warehouse only)

Preview then execute the one-file-per-dataset DDL + COPY operations. Inspect the raw Parquet schema first; DDL expects the original source field types, order and Airbyte metadata. Do not run this against an existing working database; CREATE TABLE intentionally fails if it exists.

```bash
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/orders/initial_load.sql
# After checking all files, privileges, budget and exact prefixes:
for dataset in orders order_items payments users restaurants couriers \
    courier_shifts_incentives marketing_campaigns_promos restaurant_commission_contracts \
    support_refunds_disputes app_events driver_gps_pings; do
  uv run --locked python -m cdebite.warehouse.run_sql "sql/redshift/$dataset/initial_load.sql" --apply || break
done
uv run --locked python -m cdebite.warehouse.run_sql sql/redshift/validate_all.sql --apply
```

The aggregate validation contains historical expected row counts; if your snapshot differs, reconcile against independent source/Parquet counts instead. If COPY fails, investigate its statement ID and transaction outcome before retrying. No routine re-load or drop table is safe just because a terminal timed out. Keep sources paused.

### Register the fresh initial file membership

The public repository deliberately excludes the private seed (actual ETags, file keys and Redshift query/transaction IDs). Do **not** run `initialize_loaded_files.sql` directly; it is a DDL template in this edition. Create a new inventory from your own COPY history, not from timestamps or the historical 80-file registration.

```bash
mkdir -p "$HOME/cdebite-private-evidence"
chmod 700 "$HOME/cdebite-private-evidence"
umask 077
uv run --locked python -m cdebite.warehouse.run_sql \
  sql/redshift/control/inspect_initial_load_history.sql --apply \
  > "$HOME/cdebite-private-evidence/initial_load_history.txt"
uv run --locked python checkers/verify_initial_load_files.py \
  "$HOME/cdebite-private-evidence/initial_load_history.txt" \
  --output "$HOME/cdebite-private-evidence/verified_inventory.json"
```

The verifier expects the original static baseline by default (12 completed COPY operations, 80 files, exact row counts); a fresh Airbyte generation may split physical files differently. First independently inspect each dataset's actual file count and row count, then supply a private JSON mapping of **all 12** dataset names to `[file_count, row_count]` using `--baseline-counts /private/path/counts.json`. The public edition adds this optional input so a fresh verified generation can differ in physical layout. Do not change expected numbers just to conceal failures.

Confirm COPY transactions committed, each raw-table count equals the source-file counts, every file is metadata-consistent and no additional files exist. Metadata consistency alone is not a historical checksum when original ETag is absent. Review the actual JSON report; only then generate the seed SQL. The helper does not connect to AWS.

```bash
uv run --locked python scripts/prepare_baseline_registry.py \
  --inventory "$HOME/cdebite-private-evidence/verified_inventory.json" \
  --output "$HOME/cdebite-private-evidence/initialize_loaded_files.sql" \
  --confirm-copy-committed
uv run --locked python -m cdebite.warehouse.run_sql \
  "$HOME/cdebite-private-evidence/initialize_loaded_files.sql"
# Execute the above reviewed DDL + INSERT exactly once on the new reconciled warehouse:
uv run --locked python -m cdebite.warehouse.run_sql \
  "$HOME/cdebite-private-evidence/initialize_loaded_files.sql" --apply
uv run --locked python -m cdebite.warehouse.incremental
uv run --locked python -m cdebite.warehouse.snapshot
```

The generator is a new publication/reproduction helper, not the original private registry migration. It checks evidence and writes a local SQL file only. It does not independently verify an AWS transaction or guarantee the operator's assertion. Original `validate_loaded_files.sql` has historical byte totals: use it as baseline evidence, not as a fresh-generation gate. For a new baseline, compare registry counts and bytes with your own verified inventory. Missing/modified objects, mismatches, extra snapshot objects or ambiguous COPY history require review rather than forced registration.

## 7. Connect dbt to the private warehouse

Install the Session Manager plugin separately if missing. Keep the EC2 bridge running and registered with SSM. In a separate terminal from the project root:

```bash
bash scripts/redshift_tunnel.sh
```

The script resolves its bridge ID from Terraform output and the real private workgroup endpoint from AWS. The dbt driver must see the actual hostname (certificate verification), but route it through the tunnel. Obtain the endpoint in another terminal:

```bash
endpoint=$(aws redshift-serverless get-workgroup --profile cdebite-target \
  --region eu-north-1 --workgroup-name cdebite-dev-workgroup \
  --query 'workgroup.endpoint.address' --output text)
# Review the value; remove stale conflicting tunnel-only mappings first.
printf '127.0.0.1 %s # cdebite-dbt-tunnel\n' "$endpoint" | sudo tee -a /etc/hosts
cp -n dbt/profiles.yml.example dbt/profiles.yml
uv run --locked python -m cdebite.warehouse.run_dbt debug
```

The dbt wrapper verifies account, private workgroup and loopback DNS, then gets short-lived DB credentials via the AWS API. It passes them to dbt in the environment (not a committed profile). Keep the tunnel open. The `dev` target is a naming convention, not a true access boundary.

## 8. Transform and validate

Run the profiling SQL before business modelling. For each, inspect aggregate output and record new anomalies separately:

```bash
for profile in profile_repeated_ids profile_missing_values profile_relationships \
    profile_gps_conflicts profile_sheet_types profile_business_rules; do
  uv run --locked python -m cdebite.warehouse.run_sql \
    "sql/redshift/profiling/$profile.sql" --apply || break
done
```

First build only when all raw files are reconciled, with adequate Redshift allowance. Create the transformation checkpoint once. No data or code changes should lead to a no-op after the validated build.

```bash
uv run --locked python -m cdebite.warehouse.run_sql \
  sql/redshift/control/create_dbt_layer_checkpoint.sql --apply
uv run --locked python -m cdebite.warehouse.transform_incremental
# First controlled build; models and tests, not arbitrary full-refresh/drop.
uv run --locked python -m cdebite.warehouse.transform_incremental --apply --threads 1
uv run --locked python -m cdebite.warehouse.transform_incremental
```

The current graph is 61 models and the documented integration baseline had 331 tests. The controller accepts the three known incomplete-relationship warnings, not arbitrary new warnings or errors. It does not advance checkpoint on an unsuccessful build. Read-only queries and dbt build consume Redshift resources; stop on daily limit. On an unchanged plan expect NO-OP. The checkpoint and registry are separate. Any code or lock-file change may force a full graph validation.

Check live KPI outputs:

```bash
for domain in finance delivery marketing dimensional_marts; do
  if [ "$domain" = dimensional_marts ]; then
    f=validate_dimensional_marts.sql
  else
    f="validate_${domain}_intermediate.sql"
  fi
  uv run --locked python -m cdebite.warehouse.run_sql \
    "sql/redshift/profiling/$f" --apply || break
done
```

See [KPI validation](CAPSTONE_KPI_VALIDATION.md) for how to use the results. The six model fixtures and offline suite complement rather than replace live Redshift validation.

## 9. Set up local Airflow and run the guarded master

Airflow runs separately from the project uv environment to avoid changing runtime dependencies. Local standalone uses SQLite, and the UI/API binds to loopback on port 8088. This is not a secure multi-user production deployment.

```bash
bash airflow/scripts/install_local.sh
source airflow/scripts/local_env.sh
"$AIRFLOW_BIN" standalone
```

Open local UI and use the local credentials. In another terminal source the same environment and verify no import errors:

```bash
source airflow/scripts/local_env.sh
"$AIRFLOW_BIN" dags list-import-errors
"$AIRFLOW_BIN" dags list
```

Keep Airbyte and the SSM tunnel available. Pause both legacy DAGs and verify no runs/external writers remain active. Unpause only the master after review; it is manual, one active run/task, no automatic write retry. Test the default `apply=false` path first:

```bash
"$AIRFLOW_BIN" dags unpause cdebite_master
"$AIRFLOW_BIN" dags trigger cdebite_master --conf '{"apply":false}'
```

Expect 28 green tasks and MASTER PLAN COMPLETE. Read-only mode checks current data and may consume a small amount of compute. An unresolved snapshot blocks execution. Inspect every stage before any live run.

Only with explicit operator approval, healthy dependencies, idle other writers and sufficient budget:

```bash
"$AIRFLOW_BIN" dags trigger cdebite_master --conf '{"apply":true}'
```

It serially submits the five Airbyte jobs, obtains and validates their final successful-attempt evidence, builds five new verified snapshot inventories, lands immutable telemetry, updates all twelve raw datasets and builds/tests selected dbt dependencies. MASTER VALIDATED is the success marker; do not treat a partially green DAG as a validated release. The local guard and receipts are outside Git. After a failed/uncertain job, inspect job IDs/statements, receipts and inventory before manual recovery. Do not remove guards, clear jobs or retrigger blindly. No cross-system atomic rollback is promised.

## 10. Run CI, preserve evidence, shut down appropriately

Re-run the Docker checks after reviewed changes. A private registry image was manually published in the original project; assessor reproduction builds locally and requires no private Docker login. GitHub Actions runs against the code, not real AWS. Continuous delivery is intentionally deferred. Archive only aggregate evidence and redacted screenshots. No raw event data, original logs, credentials, local state, Terraform plans/state or private inventories should be committed.

Stop Airflow standalone and the SSM tunnel when finished; remove the tunnel-only hosts mapping (`sudo sed -i '/# cdebite-dbt-tunnel$/d' /etc/hosts`). Stop the development EC2 instance if approved and idle; storage and other cloud charges can remain even when compute stops. Review actual resource usage/billing and retain the state/data needed for assessment. Do not casually destroy the data lake or state.

## Reading the implementation

See the original source code in `src/cdebite/`, DAG in `airflow/dags/cdebite_master.py`, Terraform modules, model SQL and tests. The phase-specific notes preserved in this folder explain the incremental development path, including encountered failures; they contain historical commands, not the definitive current runbook.
