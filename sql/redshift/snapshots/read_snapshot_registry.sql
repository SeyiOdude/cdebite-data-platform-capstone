-- Current snapshot membership. Incremental registrations are not involved.
SELECT dataset, s3_key, etag, size_bytes, s3_last_modified
FROM control.loaded_files
WHERE s3_bucket = :bucket
  AND load_mode = 'snapshot'
ORDER BY dataset, s3_key;
