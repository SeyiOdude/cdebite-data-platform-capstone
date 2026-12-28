# Security, publication and engineering trade-offs

## Public submission boundary

The capstone's working repository, cloud resources, source-system access and Docker Hub image remain private. This edition is a clean source snapshot based on the reviewed private main revision `4a63c802629f3500aa319d9b91ce9e401a1cc325`. No original Git history, local files, real records, credential files, logs or state were copied. The source and target IDs, bucket identifiers and five live connection IDs are replaced. The historical loaded-file seed has been removed in favour of a local, verified inventory-to-SQL generator. These changes are publication-specific; the original working environment must keep its real configuration.

Account identifiers and connection IDs are not secret keys, but publishing unnecessary infrastructure inventory increases exposure and makes others' reproduction less safe. A clean new public repository is preferable to flipping a private repository's visibility. Publishing a private repo can expose old commits, branch history, release assets, issues, PR discussions and Actions logs, even if the current tree is clean. An old leaked credential must be revoked/rotated, not merely deleted in the latest commit.

### Public submission checklist

- [ ] Confirm course/provider permission to publish source code and aggregate findings, and check any capstone data sharing/licensing terms. Do not publish source extracts or screenshots with individual records/coordinates.
- [ ] Extract the prepared source into a **new** directory; ensure no `.git` directory, credentials, local state, datasets, downloaded archives, Terraform state or private config.
- [ ] Scan all snapshot files for credentials and private identifiers, including documentation and code examples. Automated pattern scans are a defence, not a proof. Manually review results; avoid posting secret scanner output.
- [ ] Use Gitleaks (official installation instructions) or an equivalent local secret scanner; redact output. Run a filesystem scan and, once initialized, scan Git history. Ensure any result is false-positive or remediate; do not bypass findings.
- [ ] Verify all original identifiers are absent and placeholders remain. Review new files and generated architecture for any unintended details. Keep private Docker Hub repository private. Do not add any repository secrets to the public submission.
- [ ] Re-run offline Docker CI and review the public repo Actions job after push. Do not use any real AWS credentials or registry push token. Do not run live commands from the public copy.
- [ ] Create a new GitHub public repository without imported history, releases, issues or old Actions logs. Use the public URL for assessment. Original repo stays private. Before copying any evidence screenshot, crop/redact tokens, host/account identifiers and individual records.
- [ ] Check access in a signed-out browser and verify README, hierarchy, diagram and validation instructions render. Keep a copy of the private working repo; never force-push its history into the submission repo.

If an assessor explicitly requires the original repository URL, do not change its visibility until its **entire history across all branches/tags** and GitHub-side artifacts are reviewed for secrets, source records and identifiers. Coordinate any necessary history rewriting/rotation separately; a clean HEAD is not sufficient. A fresh submission repository avoids those risks and keeps the validated pipeline intact.

## Security controls implemented

| Boundary | Implementation | Remaining issue / improvement |
|---|---|---|
| Source/target identity | Separate named AWS profile sessions and explicit STS account guards; source read access separated from target writes | Prefer SSO/short-lived roles; centralise environment configuration; verify permissions and connector credential rotation regularly. |
| S3 lake and state | Versioning, SSE-S3, block public access, deny insecure transport; data-lake ownership enforced; destruction protection | Consider organisation controls, KMS keys with separate policy where required, lifecycle and classified retention, Object Lock for appropriate immutable evidence, data access logs and cleanup. |
| Airbyte destination | Dedicated IAM user, scoped object actions to only Supabase and Sheets landing prefixes | Long-lived key risk; use role/short-lived workload identity where supported, rotate, minimise List/Delete grants. Full-refresh needs replacement access. |
| Warehouse access | Private workgroup, required SSL, scoped COPY role for raw/manifests; managed admin password | Dedicated least-privilege database principals, separate analyst roles and environments, row/column access policy; avoid administrator tasks in ordinary pipeline. Serverless encryption defaults/actual KMS policy should be verified before regulated use. |
| Local dbt access | SSM port forwarding, no inbound bridge SG rules, only bridge-to-warehouse 5439; temporary DB credentials with full hostname validation | Bridge has public IP for outbound SSM HTTPS and costs; move to private worker/VPC endpoints when justified. A local hosts entry is a dev workaround, not deployment architecture. |
| Airbyte API and Airflow | Protected local application credential file, no proxy/redirect, redacted errors, submission receipts; UI/API loopback; separate venv | Standalone SQLite and local authentication not production-grade; use PostgreSQL metadata, TLS/private network/SSO, secrets backend and restricted service identities. Non-public job-info API is version-sensitive. |
| Analytical privacy | Customer name/email/phone and courier contact fields excluded from staging; restrict raw and necessary coordinates/events | IDs and GPS can still be sensitive or identifying. Minimise and aggregate, restrict access, apply retention/deletion rules, review event properties and masking. |
| Docker/CI | Non-root runtime, allowlisted build context/secret excludes, locked dependencies, GitHub token read-only, pinned checkout revision; no live cloud credentials; tests networking disabled | Base image tag mutable; pin trusted digests, use dependency updates/scanning and SBOM, attest/sign/reproducibly release images after review. Private registry remains private; CD not implemented. |
| Logs and state | SQL statement IDs and run-scoped receipts, local guards; no passwords committed; raw logs and inventories kept private | Validate redaction, restricted central logs, encrypted backups, rotation, disaster recovery. Logs/IDs may reveal network/object metadata; publish only reviewed aggregate evidence. |

## Engineering choices, alternatives and limitations

| Choice | Why it made sense here | Trade-off / alternative |
|---|---|---|
| Batch Airbyte + Python ingest vs streaming/Kafka | Available data is static, connectors simplify initial copy and incremental append; Boto3 gives explicit file control for telemetry | Continuous log CDC, Debezium/Kafka or managed ingestion if freshness requires it; introduces offsets, schema governance and delivery/replay complexity. |
| S3 raw + Redshift Serverless vs direct DB extracts | Durable Parquet landing supports independent replay/inspection and SQL warehouse fits business analysis; separates ingestion and transforms | Data duplication, schema evolution and compute/storage cost. Athena/lakehouse (Iceberg), Databricks or Snowflake could suit other workloads; use evidence and team's skills to choose. |
| Terraform infrastructure vs console clicks | Reviewed, repeatable modules and remote state; explicit guardrails | Bootstrap requires care and drift checks; secrets/state sensitive; account IDs and region config need central parameters. |
| Redshift COPY/Data API vs INSERT per row | Parallel columnar bulk load, versioned SQL, transaction registers files | Large batches/manifest limits and timeouts; warehouse COPY behavior is not a version-pinned S3 read. If objects change mid-load, a metadata check cannot fully close the race. Prefer versioned immutable key contract and managed concurrency. |
| File registry/checkpoint vs max updated_at | Handles late old events, same timestamp and snapshot generation changes; commit only on successful operation | Does not identify changed row lineage and cannot support silent deletes; add load ID/CDC change keys and explicit tombstones. |
| Snapshot full refresh vs append | Complete smaller operational tables and couriers, verify exact finalized membership and count then replace transactionally | Prohibits empty/ambiguous/overlarge snapshots currently; historical membership replaced; use versioned generations and SCD2 where required. |
| dbt layers/semantic facts vs one wide table | Contracts, testability, stable grains and reusable BI models | Rebuild costs; avoid inherited historical misinterpretation. Explicit SCD2 and temporal identity for mutable dimensions later; effective-dated commission is already matched by placement date. |
| Named-column MERGE pilot | Reliable NULL transitions and stable key semantics even when physical order differs | Scans complete candidates; key removals require reviewed rebuild, not blind deletion. Hash diff/change ledgers and event lineage could prune scans. |
| Local Airflow vs managed service | Useful for learning, low idle cloud cost, serial orchestration and explicit apply controls | Laptop availability, single local lock, limited scaling; managed Airflow/PostgreSQL or ECS/other private runner when unattended SLA warrants cost and complex network/IAM. |
| Offline GitHub Actions vs live CI | No AWS credentials, charges or data mutation; catches regression such as outdated fixture handling of Jinja | It does not prove live integration. Add isolated sandbox cloud integration, Terraform plan/lint, artifact checks and restricted promotion. |

The master DAG is not a distributed transaction. Individual COPY/registry and snapshot replacements are transactional, but Airbyte jobs, S3 and dbt commits have different boundaries. The checkpoint guards publication but cannot undo a partial dbt build. Do not serve unvalidated changes as a new release. A production design should build into versioned schemas and promote only after tests; add reliable distributed locks, retries with idempotency keys, dead-letter/quarantine policy, and explicit recovery runbooks.

## Roadmap after submission

1. Publication-safe configuration and tests: move account/endpoint/connection configuration to validated private config and remove installation literals; secret scanning and dependency/image scanning as CI checks.
2. Release automation: a successful main validation can publish an immutable digest with commit tag to the private Docker registry and record provenance; CD is separate from automatic cloud deployment.
3. Observability: task-level alerts and run IDs, source freshness/lag, completeness and registry/warehouse reconciliation, Redshift budget and cost metrics, structured redacted logs and a clear incident/recovery policy.
4. Data reliability: versioned immutable objects with ingestion lineage, distributed locks, explicit deletes and CDC, complete history and atomic versioned marts.
5. Business completeness: verified finance policies/settlement/fees, real payroll and bonus rules, meal-ready and promise timestamps, full session traffic and campaign spend/exposure; BI dashboards only on validated mart contracts with documented denominators.
6. Governance and scalability: access roles and masking, retention, warehouse performance/cost tuning using real workload, formal production deployment only once value, availability and cost justify it.
