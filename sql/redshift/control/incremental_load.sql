-- Template: run through the incremental Python loader, not run_sql directly.
-- All five statements execute in one Data API batch transaction.
-- Lock first, before the transaction takes its data snapshot, so competing
-- loaders using this control table cannot both claim the same paths.
LOCK TABLE ${registry_table};

-- A stale loading plan must fail BEFORE COPY. Redshift enforces NOT NULL
-- but does not enforce UNIQUE constraints. A duplicate claim inserts NULL
-- into this session-local guard and aborts the entire transaction.
CREATE TEMP TABLE cdebite_load_guard (
    no_duplicate SMALLINT NOT NULL
);

INSERT INTO cdebite_load_guard (no_duplicate)
SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE NULL END
FROM ${registry_table}
WHERE dataset = ${dataset_literal}
  AND s3_bucket = ${bucket_literal}
  AND s3_key IN (${file_keys});

-- Load only the exact new object paths in the generated manifest.
COPY ${raw_schema}.${dataset}
FROM ${manifest_uri}
IAM_ROLE default
MANIFEST
FORMAT AS PARQUET
${serialization_option};

-- Register files only after COPY succeeds, inside the same transaction.
-- Query and transaction IDs are nullable for new loads. The load_id is a
-- UUID also used in the manifest path. Timestamps are treated as UTC.
INSERT INTO ${registry_table} (
    dataset, load_mode, s3_bucket, s3_key, etag, size_bytes,
    s3_last_modified, metadata_observed_at, load_id, loaded_at,
    registered_at, registration_method, redshift_query_id, redshift_transaction_id
)
VALUES
${registration_values};
