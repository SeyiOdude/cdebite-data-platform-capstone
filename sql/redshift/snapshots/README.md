# Snapshot refresh

The five snapshot datasets (couriers and four Google Sheets) are currently
static. Do not reload the initial snapshot to demonstrate a refresh.

## Plan and test

From the repository root:

```bash
uv run --locked python -m unittest discover -s tests -p 'test_snapshot.py' -v
uv run python -m cdebite.warehouse.snapshot
```

The plan contacts S3 and Redshift but does not write anything. With the
unchanged baseline, expect five UNCHANGED datasets. If files are added,
removed or changed, the plan reports REVIEW_REQUIRED. It never guesses
which files form the latest complete snapshot.

## Refresh when a source actually changes

First, obtain evidence of a completed full-refresh ingestion run and verify
its complete file set and source row count. Do not select all historical
objects or assume a single latest file is sufficient. Record that evidence
in a JSON inventory with this structure (example placeholders, not actual
approved data):

```json
{
  "dataset": "couriers",
  "source_run_id": "successful-ingestion-run-id",
  "expected_rows": 155,
  "files": [
    {
      "key": "raw/supabase/cde_capstone_project/couriers/new-part.parquet",
      "etag": "actual-etag",
      "size_bytes": 12345,
      "last_modified": "2026-12-23T12:00:00+00:00"
    }
  ]
}
```

Preview the selection and only apply after confirming the full snapshot:

```bash
uv run python -m cdebite.warehouse.snapshot --dataset couriers --inventory /path/to/verified_snapshot.json
uv run python -m cdebite.warehouse.snapshot --dataset couriers --inventory /path/to/verified_snapshot.json --apply
```

The current static capstone does not require either command with inventory.
The loader checks object identities; it cannot independently prove source
run completeness. The operator or future ingestion orchestration must
supply reliable evidence. Producers must keep the selected objects immutable
during COPY. The current implementation intentionally refuses empty snapshots
and supports at most 50 files per snapshot, adequate for this capstone.

## Database and audit behaviour

A single Data API batch locks the shared registry, checks that the previous
snapshot membership has not changed, copies the verified manifest to a
temporary staging table, verifies the expected row count, deletes and
replaces the target rows, and replaces that dataset's snapshot registry
membership. There is no TRUNCATE or dropping/recreating the target table.
A failed batch should roll back all warehouse changes. Incremental datasets
and their registry records are not modified.

Snapshot rows in control.loaded_files represent the **currently loaded**
snapshot, not an append history. The loader preserves the approved inventory
and COPY manifest in S3 under manifests/redshift/snapshots/ with the same
load ID; it does not delete old source objects. Registry query/transaction
IDs are left NULL as in the incremental loader. Redshift statement IDs are
printed. The initial baseline reconciliation SQL uses fixed counts and
must not be interpreted as a current reconciliation after a real refresh.

If a statement times out, inspect its ID before retrying. Failed warehouse
transactions may leave the uploaded manifest and inventory for audit.

This loader has offline tests only. Test a changed snapshot in an isolated
QA environment before allowing a real source refresh or scheduling this
operation. The unchanged read-only plan is safe for the present project.
