-- Read the already-registered object identities for append-only streams.
-- :bucket is a named Redshift Data API parameter supplied by the Python loader.
SELECT
    dataset,
    s3_key,
    etag,
    size_bytes,
    s3_last_modified
FROM ${registry_table}
WHERE s3_bucket = :bucket
  AND load_mode = 'incremental'
ORDER BY dataset, s3_key;
