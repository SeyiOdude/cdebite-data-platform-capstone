-- Control metadata only. No warehouse data is changed.
CREATE TABLE IF NOT EXISTS control.dbt_layer_checkpoint (
    target_name VARCHAR(32) NOT NULL,
    layer_name VARCHAR(32) NOT NULL,
    dataset VARCHAR(64) NOT NULL,
    registry_fingerprint CHAR(64) NOT NULL,
    code_fingerprint CHAR(64) NOT NULL,
    run_id VARCHAR(64) NOT NULL,
    validated_at TIMESTAMP NOT NULL
)
DISTSTYLE ALL;
