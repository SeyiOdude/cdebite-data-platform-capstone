# Incremental raw loading

The initial snapshot has been reconciled (12 tables, 80 files, 235,920
rows). This loader handles only the seven append-mode datasets. Five
snapshot datasets are deliberately excluded and require a separate refresh
strategy.

## Files

- `src/cdebite/warehouse/incremental.py`: discovery, planning and execution.
- `sql/redshift/control/read_incremental_registry.sql`: read registered files.
- `sql/redshift/control/incremental_load.sql`: one transactional SQL template.
- `tests/test_incremental.py`: offline tests with mocked AWS services.

Run the template through the Python loader rather than directly through
`run_sql.py`; the Python loader fills in the file list and manifest path.

## Run from the project root

1. Test locally:

   ```bash
   uv run --locked python -m unittest discover -s tests -p 'test_incremental.py' -v
   ```

2. Plan all append datasets (queries AWS but does not write S3 or Redshift data):

   ```bash
   uv run python -m cdebite.warehouse.incremental
   ```

   With the unchanged baseline, expect 75 skipped files, zero new files and
   zero loaded files. If new files exist, review them before applying.

3. Apply to a single dataset after reviewing its plan:

   ```bash
   uv run python -m cdebite.warehouse.incremental --dataset orders --apply
   ```

   If no new files exist, apply is a no-op. This command does not truncate
   or recreate an existing table. An apply always re-discovers current files.

## Loading contract

The loader compares object key, ETag, size and last-modified time with
`control.loaded_files`. Missing or modified registered objects cause a
failure rather than an automatic reload. The initial registry must already
exist and have a baseline for the selected dataset.

For new files, the loader rechecks S3 metadata and creates a JSON manifest
under `manifests/redshift/<dataset>/<load_id>.json` specifying exact Parquet
file locations and byte lengths. Each batch contains up to 50 files.

One Redshift Data API batch locks the registry, rejects an already
claimed file path, executes COPY, and inserts the matching registry rows
in the same transaction. The manifest is retained for auditing; a failed
batch may leave a manifest but should not leave committed data or registry
changes from that batch. Earlier successful batches are independent.
The registry UUID matches the manifest filename; execution statement IDs
are printed. The query/transaction ID fields are left NULL for incremental
loads. Registry timestamps are treated as UTC.

File paths must remain immutable through COPY. A HEAD check cannot pin the
object's version for Redshift. Keep producers paused during the first
live test; do not manually COPY the same objects outside this loader.
File-level idempotency does not deduplicate business IDs or records
repeated across different files. Such transformations belong downstream.

If the Data API reports a timeout, interruption, or uncertain outcome,
inspect the printed statement ID (and retained manifest) before retrying.
Do not rerun the initial-load SQL or reset the registry.

The AWS target profile must have permission to list/read raw objects,
write manifests and invoke the Data API. Redshift's COPY role needs to
read raw and manifest objects. Use the existing project configuration.


## Live integration test for a static capstone source

Run the tests first:

```bash
uv run --locked python -m unittest discover -s tests -p 'test_incremental.py' -v
```

Then run the isolated integration test:

```bash
uv run --with pyarrow python checkers/test_incremental_live.py --apply
```

The test deliberately writes only synthetic objects under
`raw/_qa_incremental/<run_id>/orders/`, manifests under
`manifests/qa_incremental/<run_id>/`, and two tables under a unique
`qa_incremental_<run_id>` schema in the existing development database.
The real registry is used solely as the schema template for an empty QA
registry. Normal incremental CLI commands still target the original
raw tables and registry. No source database changes are needed.

The script loads two baseline records, adds a new three-row file, then
reruns the same loader. It checks the expected row counts, distinct IDs,
total amount, non-null nested metadata and the exact fixture registry
after each phase. Expected result: five rows, two registered files, and
zero new files on the rerun.

The test requires S3 PUT and Redshift CREATE SCHEMA/TABLE privileges;
it will incur small S3 and Redshift usage charges. It retains the
generated QA resources and prints the run ID for verification and
subsequent targeted cleanup. Do not rerun an uncertain/failed test
without inspecting the printed statement ID and QA paths first.
Because the bucket is versioned, cleanup should consider object versions.
