-- Test-only schema, unique to each execution. Never use a raw_data target.
CREATE SCHEMA ${qa_schema};

-- Small synthetic dataset including nested metadata to exercise Parquet SUPER.
CREATE TABLE ${qa_schema}.orders (
    order_id VARCHAR(32) NOT NULL,
    amount BIGINT NOT NULL,
    metadata SUPER
)
DISTSTYLE AUTO;

-- Reuse the existing registry structure, without copying any baseline rows.
CREATE TABLE ${qa_schema}.loaded_files (LIKE control.loaded_files);
