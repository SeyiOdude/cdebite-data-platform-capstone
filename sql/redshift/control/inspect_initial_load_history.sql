-- CDEBite: inspect the existing Redshift initial-load history.
-- Both statements are read-only. Do not reload or modify raw warehouse tables.
-- Run while the original load history is still available.

-- 1. Review every COPY attempt from the CDEBite raw S3 landing area.
-- Keep unsuccessful attempts visible. A completed COPY is not, by itself,
-- proof that its containing transaction committed.
SELECT
    TRIM(table_name) AS table_name,
    query_id,
    transaction_id,
    status AS copy_status,
    source_file_count,
    file_count_scanned,
    loaded_rows,
    error_count,
    start_time,
    end_time,
    data_source
FROM sys_load_history
WHERE database_name = CURRENT_DATABASE()
  AND data_source LIKE '%cdebite-data-lake-000000000000-eu-north-1/raw/%'
ORDER BY table_name, start_time, query_id;

-- 2. Recover the file identities recorded by Redshift for those COPY attempts.
-- ETags and last-modified times help compare the loaded objects with S3 now.
-- Use LEFT JOIN so a missing file-level history record remains visible.
-- Do not sum loaded_rows from this detail report; it belongs to the COPY
-- command in the first report. Missing or truncated file names need review.
SELECT
    TRIM(h.table_name) AS table_name,
    h.query_id,
    h.transaction_id,
    h.status AS copy_status,
    TRIM(d.file_name) AS file_name,
    TRIM(d.file_etag) AS file_etag,
    d.file_last_modified,
    d.record_time
FROM sys_load_history AS h
LEFT JOIN sys_load_detail AS d
    ON h.query_id = d.query_id
   AND h.user_id = d.user_id
WHERE h.database_name = CURRENT_DATABASE()
  AND h.data_source LIKE '%cdebite-data-lake-000000000000-eu-north-1/raw/%'
ORDER BY table_name, h.query_id, file_name, d.record_time;
