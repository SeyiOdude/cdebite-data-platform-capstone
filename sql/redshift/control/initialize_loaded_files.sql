-- Public capstone template: DO NOT execute directly.
-- Generate a fresh DDL + INSERT SQL transaction from independently verified COPY evidence
-- with scripts/prepare_baseline_registry.py. The original private 80-file seed is excluded.

CREATE SCHEMA IF NOT EXISTS control;

-- One entry represents an object included in a completed load operation.
-- Keys/ETags identify the object; redshift_query_id is optional for future
-- transactional registrations, where the query ID is not yet available.
-- No uniqueness constraint is declared: Redshift does not enforce it.
-- The incremental loader must prevent duplicate claims/loads.
CREATE TABLE control.loaded_files (
    dataset                 VARCHAR(128) NOT NULL,
    load_mode               VARCHAR(16) NOT NULL,
    s3_bucket               VARCHAR(63) NOT NULL,
    s3_key                  VARCHAR(1024) NOT NULL,
    etag                    VARCHAR(256) NOT NULL,
    size_bytes              BIGINT NOT NULL,
    s3_last_modified        TIMESTAMP NOT NULL,
    metadata_observed_at    TIMESTAMP NOT NULL,
    load_id                 VARCHAR(128) NOT NULL,
    loaded_at               TIMESTAMP NOT NULL,
    registered_at           TIMESTAMP NOT NULL,
    registration_method     VARCHAR(32) NOT NULL,
    redshift_query_id       BIGINT,
    redshift_transaction_id BIGINT
)
DISTSTYLE AUTO;
