# CDEBite — isolated live incremental acceptance test

## What this validates

The baseline controller has already validated 61 models and 331 tests (three accepted
warnings), committed its checkpoint, and returned NO-OP on an unchanged plan and apply.
This additional integration test verifies actual Redshift MERGE insert/update/replay
behaviour, without writing to any business/raw/control table.

The runner creates a fresh local dbt project and a unique Redshift schema named
`cdebite_inc_fixture_<12 hex digits>`. It uses the existing temporary credential and
SSM TLS-verified connection helper. It copies the installed SQL for the three
incremental fact models, three staging models and two session intermediates;
only source references are redirected to synthetic fixture models. Upstream finance,
delivery, marketing history and shift models are explicitly stubbed with typed values or
empty relations; this is not a new finance/operations validation. No business rows are
read. No production source ingestion or control metadata is changed.

| Fixture | Baseline | Changed batch | Identical replay |
|---|---|---|---|
| Orders | 1 placed order | corrected existing order + new order | 2 orders, same data |
| Payments | failed and pending attempts | existing attempt becomes succeeded + new attempt | 3 attempts, same data |
| Sessions | 1 session with a funnel gap | late item event repairs chronology; new customer shares session ID | 2 distinct customer-session pairs |
| App receipts | 4 events | late receipt, duplicate receipt, new session | no additional staged duplicates |

Each batch builds 15 models and runs three singular tests (expected fixture values,
real incremental fact key-set conservation, and real event receipt conservation).
Each changed/replay build must show MERGE for all three pilot models in the debug log.
Expected candidate deltas were 2 per fact on the changed batch and 0 per fact on an
identical replay in the offline simulation. The live test checks the final expected
values and uniqueness after both runs; it does not claim physical zero writes on replay
unless adapter metrics explicitly confirm that.

## Installation

Extract this ZIP in the CDEBite repository root. No existing file is overwritten.

    unzip -n cdebite_live_incremental_fixture.zip
    uv run python checkers/check_redshift_incremental_fixture.py

The default command generates a temporary local project and prints PREPARE ONLY.
It makes no AWS calls. It verifies referenced model names and the installed MERGE pattern.

## Execute on Redshift

Keep the SSM tunnel open. Run only if the daily compute budget still has room.
Do not run ingestion or the normal controller concurrently.

    uv run python checkers/check_redshift_incremental_fixture.py --apply

Expected output: PASS for baseline, changed and unchanged replay, cleanup confirmed,
then a final PASS and local evidence directory. Each phase writes run-results JSON
to the local temporary project; the profile uses environment placeholders, not
stored credentials. Logs and artifacts should remain local; do not commit them.

The runner explicitly creates a new random schema without IF NOT EXISTS so an existing
schema cannot be silently adopted. Only after confirmed creation will it attempt to
drop that exact schema in a finally block. This is intentional fixture cleanup.
If creation fails because the database role cannot create a schema, stop and share
the error: do not grant broad CREATE or admin privileges. A failed or interrupted
schema creation/cleanup can leave an isolated schema; review the printed name and
status before manually cleaning it up. Never drop a business schema. A successful
cleanup is part of the test. A failure after MERGE does not change the real checkpoint.

## Verification scope

The original controller's committed-registry fingerprint change detection, late-file
selection and checkpoint safety have offline unit coverage. This fixture exercises
live Redshift dbt MERGE and late event chronology, but does not perform a real
S3/COPY ingestion or a changed-data controller checkpoint commit. A fully isolated
end-to-end ingestion-to-checkpoint environment is still a future test. The business
controller should remain unchanged/NO-OP after the fixture is removed.

Offline generation of the project was checked against the previous installed code
packs, and actual model/test SQL rendered and executed in a SQLite compatibility
simulation (MERGE was modeled as deterministic replace-by-key for that simulation).
Only the user's `--apply` invocation can validate Redshift itself.
