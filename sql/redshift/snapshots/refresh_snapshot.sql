-- One Data API batch transaction; executed only by the Python snapshot loader.
-- Lock before reading the registry to reject a concurrent/stale refresh plan.
LOCK TABLE control.loaded_files;

CREATE TEMP TABLE cdebite_snapshot_guard (
    valid SMALLINT NOT NULL
);

-- Check that current snapshot membership still matches the reviewed baseline.
INSERT INTO cdebite_snapshot_guard (valid)
SELECT CASE
    WHEN COUNT(*) = ${old_count}
     AND COUNT(DISTINCT s3_key) = ${old_count}
     AND SUM(CASE WHEN ${old_identity_matches} THEN 1 ELSE 0 END) = ${old_count}
    THEN 1 ELSE NULL
END
FROM control.loaded_files
WHERE dataset = ${dataset_literal}
  AND s3_bucket = ${bucket_literal}
  AND load_mode = 'snapshot';

-- Load and reconcile the new snapshot before touching the existing raw data.
CREATE TEMP TABLE cdebite_snapshot_stage (LIKE raw_data.${dataset});

COPY cdebite_snapshot_stage
FROM ${manifest_uri}
IAM_ROLE default
MANIFEST
FORMAT AS PARQUET SERIALIZETOJSON;

INSERT INTO cdebite_snapshot_guard (valid)
SELECT CASE WHEN COUNT(*) = ${expected_rows} THEN 1 ELSE NULL END
FROM cdebite_snapshot_stage;

-- DELETE, unlike TRUNCATE, does not force a transaction commit in Redshift.
DELETE FROM raw_data.${dataset};

INSERT INTO raw_data.${dataset}
SELECT * FROM cdebite_snapshot_stage;

-- Snapshot registrations describe the CURRENT raw table, not append history.
-- The original snapshot files and the new manifest/inventory remain in S3.
DELETE FROM control.loaded_files
WHERE dataset = ${dataset_literal}
  AND s3_bucket = ${bucket_literal}
  AND load_mode = 'snapshot';

INSERT INTO control.loaded_files (
    dataset, load_mode, s3_bucket, s3_key, etag, size_bytes,
    s3_last_modified, metadata_observed_at, load_id, loaded_at,
    registered_at, registration_method, redshift_query_id, redshift_transaction_id
)
VALUES
${registration_values};
