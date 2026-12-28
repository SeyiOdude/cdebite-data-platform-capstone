"""Registry-driven dbt change planning and validated checkpoint commits.

Read-only plan by default. No dbt work if both data and transformation code
are unchanged. The registry is a dataset-level change signal, not row lineage.
Use one serialized writer and quiesce raw ingestion for the entire dbt run.
"""
import argparse
from collections import defaultdict
from contextlib import contextmanager
import fcntl
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
TARGET = "dev"
LAYERS = ("staging", "intermediate", "marts")
SOURCES = {
    "orders": ("supabase", "incremental"),
    "order_items": ("supabase", "incremental"),
    "payments": ("supabase", "incremental"),
    "restaurants": ("supabase", "incremental"),
    "users": ("supabase", "incremental"),
    "couriers": ("supabase", "snapshot"),
    "courier_shifts_incentives": ("google_sheets", "snapshot"),
    "marketing_campaigns_promos": ("google_sheets", "snapshot"),
    "restaurant_commission_contracts": ("google_sheets", "snapshot"),
    "support_refunds_disputes": ("google_sheets", "snapshot"),
    "app_events": ("telemetry", "incremental"),
    "driver_gps_pings": ("telemetry", "incremental"),
}
# Exact known warning test IDs from the existing dbt manifest.
EXPECTED_WARNINGS = {
    "test.cdebite.relationships_stg_orders_promo_code__promo_code__ref_stg_marketing_campaigns_promos_.d754906f5c",
    "test.cdebite.relationships_stg_support_refunds_disputes_order_id__order_id__ref_stg_orders_.c815bcba06",
    "test.cdebite.relationships_stg_app_events_promo_code__promo_code__ref_stg_marketing_campaigns_promos_.041d46d1c1",
}
HEX64 = re.compile(r"^[0-9a-f]{64}$")


def fingerprint(value):
    """Canonical digest; order of records must be canonicalized by caller."""
    return hashlib.sha256(json.dumps(value, ensure_ascii=True, separators=(",", ":"),
        sort_keys=True).encode("utf-8")).hexdigest()


def registry_fingerprints(rows):
    """Hash *every* registered identity in each dataset; no time-boundary ambiguity.

    Snapshot membership can shrink/change. Append membership can grow.
    Includes load identity so a verified replacement using the same object is visible.
    Refuse missing baselines, unexpected datasets and duplicate claims.
    """
    groups = defaultdict(list)
    seen = set()
    for row in rows:
        dataset, mode, bucket, key, etag, size, modified, load_id, registered = row
        if dataset not in SOURCES or mode != SOURCES[dataset][1]:
            raise ValueError(f"Unexpected registry dataset/mode: {dataset}/{mode}")
        if any(v in ("","NULL",None) for v in (key,etag,modified,registered)) or int(size) <= 0:
            raise ValueError(f"Incomplete registry identity: {dataset}/{key}")
        identity = (dataset, bucket, key)
        if identity in seen:
            raise ValueError(f"Duplicate registry identity: {dataset}/{key}")
        seen.add(identity)
        groups[dataset].append([mode, bucket, key, etag, int(size), modified, load_id, registered])
    if set(groups) != set(SOURCES):
        raise ValueError(f"Missing dataset registry baseline: {sorted(set(SOURCES)-set(groups))}")
    return {dataset: fingerprint(sorted(values, key=lambda row: (row[1],row[2])))
        for dataset,values in groups.items()}


def code_fingerprint(root=ROOT):
    """Hash versioned transformation definitions, not local profiles/credentials/logs."""
    dbt = root / "dbt"
    paths = []
    for folder in ("models", "macros", "tests", "seeds", "snapshots"):
        paths.extend(p for p in (dbt / folder).rglob("*") if p.is_file()
                     and p.suffix.lower() in (".sql",".yml",".yaml",".csv",".py"))
    for rel in ("dbt/dbt_project.yml","dbt/packages.yml","dbt/package-lock.yml",
                "pyproject.toml","uv.lock","src/cdebite/warehouse/transform_incremental.py",
                "src/cdebite/warehouse/run_dbt.py"):
        p = root / rel
        if p.is_file():
            paths.append(p)
    if not paths or not (dbt / "dbt_project.yml").is_file():
        raise ValueError("Missing dbt project.")
    return fingerprint([[str(p.relative_to(root)),hashlib.sha256(p.read_bytes()).hexdigest()]
        for p in sorted(set(paths))])


def checkpoint_map(rows):
    """Validate checkpoint shape; fail closed on duplicate or corrupt metadata."""
    result = {}
    for layer,dataset,registry,code,run_id in rows:
        key=(layer,dataset)
        if layer not in LAYERS or dataset not in SOURCES or key in result:
            raise ValueError(f"Unexpected or duplicate checkpoint: {key}")
        registry=registry.strip(); code=code.strip()
        if not HEX64.fullmatch(registry) or not HEX64.fullmatch(code) or not re.fullmatch(r"[0-9a-f-]{36}", run_id):
            raise ValueError(f"Invalid checkpoint: {key}")
        result[key]=(registry,code,run_id)
    return result


def plan(fingerprints, checkpoints, code):
    """Select full graph on new code/incomplete initialization; otherwise changed sources."""
    expected={(layer,dataset) for layer in LAYERS for dataset in SOURCES}
    if set(checkpoints)!=expected:
        return {"full_graph":True,"reason":"missing_or_incomplete_checkpoint",
                "datasets":sorted(SOURCES),"selectors":[]}
    if any(row[1]!=code for row in checkpoints.values()):
        return {"full_graph":True,"reason":"transformation_code_changed",
                "datasets":sorted(SOURCES),"selectors":[]}
    changed=sorted(dataset for dataset,identity in fingerprints.items()
                   if any(checkpoints[layer,dataset][0]!=identity for layer in LAYERS))
    return {"full_graph":False,"reason":"registered_dataset_changes" if changed else "unchanged",
            "datasets":changed,"selectors":[f"source:{SOURCES[d][0]}.{d}+" for d in changed]}


def validated_results(path):
    """Only successful model/test results and the three known warnings may advance state."""
    output=json.loads(path.read_text(encoding="utf-8"))
    results=output.get("results",[])
    if not results or not any(r.get("unique_id","").startswith("model.") for r in results):
        raise RuntimeError("No successful model run evidence; refusing to checkpoint.")
    rejects=[]
    for row in results:
        node=row.get("unique_id",""); status=str(row.get("status","")).lower()
        if status not in ("success","pass") and not (status=="warn" and node in EXPECTED_WARNINGS):
            rejects.append((node,status))
    if rejects:
        raise RuntimeError(f"Unapproved dbt result(s): {rejects}")
    return len(results)


def read_rows(client, run_sql, sql, params=None):
    kwargs={"WorkgroupName":run_sql.WORKGROUP,"Database":run_sql.DATABASE,"Sql":sql}
    if params:kwargs["Parameters"]=params
    sid=client.execute_statement(**kwargs)["Id"]
    print(f"Control statement ID: {sid}",flush=True)
    run_sql.wait_for_statement(client,sid,600)
    return [tuple(run_sql.decode_field(field) for field in row)
            for page in client.get_paginator("get_statement_result").paginate(Id=sid)
            for row in page.get("Records",[])]


def read_registry(client,run_sql,bucket):
    rows=read_rows(client,run_sql,"""SELECT dataset,load_mode,s3_bucket,s3_key,etag,size_bytes,
        s3_last_modified,load_id,registered_at FROM control.loaded_files
        WHERE s3_bucket=:bucket ORDER BY dataset,s3_key""",
        [{"name":"bucket","value":bucket}])
    return registry_fingerprints(rows)


def read_checkpoints(client,run_sql):
    rows=read_rows(client,run_sql,"""SELECT layer_name,dataset,registry_fingerprint,code_fingerprint,run_id
        FROM control.dbt_layer_checkpoint WHERE target_name=:target ORDER BY layer_name,dataset""",
        [{"name":"target","value":TARGET}])
    return checkpoint_map(rows)


def commit_checkpoint(client,run_sql,fp,code,run_id,previous):
    """Replace all layer records atomically *after* the complete selected graph passes.

    Does not make dbt's multiple model transactions atomic. A scheduler must
    serialize ingestion + transforms and gate consumers on successful runs.
    """
    assert HEX64.fullmatch(code) and re.fullmatch(r"[0-9a-f-]{36}",run_id)
    rows=[]
    for layer in LAYERS:
        for dataset in sorted(SOURCES):
            assert HEX64.fullmatch(fp[dataset])
            rows.append(f"('{TARGET}','{layer}','{dataset}','{fp[dataset]}','{code}','{run_id}',GETDATE())")
    insert="""INSERT INTO control.dbt_layer_checkpoint
        (target_name,layer_name,dataset,registry_fingerprint,code_fingerprint,run_id,validated_at)
        VALUES """+",\n".join(rows)
    # Recheck reviewed metadata under lock, inside the same transaction.
    matches=[]
    for (layer,dataset),(old_fp,old_code,old_run) in previous.items():
        assert layer in LAYERS and dataset in SOURCES
        assert HEX64.fullmatch(old_fp) and HEX64.fullmatch(old_code) and re.fullmatch(r"[0-9a-f-]{36}",old_run)
        matches.append(f"(layer_name='{layer}' AND dataset='{dataset}' AND registry_fingerprint='{old_fp}' AND code_fingerprint='{old_code}' AND run_id='{old_run}')")
    conditions=" OR ".join(matches) or "1=0"
    guard=f"""INSERT INTO cdebite_transform_guard(guard_ok)
        SELECT CASE WHEN COUNT(*)={len(previous)}
            AND COALESCE(SUM(CASE WHEN {conditions} THEN 1 ELSE 0 END),0)={len(previous)}
            THEN 1 ELSE NULL END
        FROM control.dbt_layer_checkpoint WHERE target_name='{TARGET}'"""
    statements=["LOCK TABLE control.dbt_layer_checkpoint",
                "CREATE TEMP TABLE cdebite_transform_guard (guard_ok SMALLINT NOT NULL)",guard,
                f"DELETE FROM control.dbt_layer_checkpoint WHERE target_name='{TARGET}'",insert]
    sid=run_sql.submit(client,statements)
    print(f"Checkpoint transaction ID: {sid}",flush=True)
    run_sql.wait_for_statement(client,sid,600)


@contextmanager
def local_lock():
    """Prevents simultaneous local runners. Not a distributed Airflow lock."""
    path=ROOT/"dbt"/"target"/"cdebite_transform.lock"
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("a") as handle:
        try:fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as error:raise RuntimeError("Another local transformation is running.") from error
        yield


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply",action="store_true",help="Execute selected dbt graph and commit validated state.")
    parser.add_argument("--threads",type=int,default=1)
    args=parser.parse_args(argv)
    if args.threads<1:parser.error("--threads must be positive")
    # Lazy imports permit offline unit tests with no AWS credentials.
    from cdebite.warehouse import run_sql
    from cdebite.warehouse.incremental import BUCKET
    from botocore.exceptions import BotoCoreError,ClientError
    try:
        with local_lock():
            client=run_sql.connect()
            code=code_fingerprint()
            before=read_registry(client,run_sql,BUCKET)
            previous=read_checkpoints(client,run_sql)
            decision=plan(before,previous,code)
            print(json.dumps(decision,indent=2),flush=True)
            if not decision["datasets"]:
                print("NO-OP: registered data and transformation code unchanged.")
                return 0
            command=[sys.executable,"-m","cdebite.warehouse.run_dbt","build","--target",TARGET,
                     "--threads",str(args.threads)]
            if not decision["full_graph"]:
                command += ["--select",*decision["selectors"]]
            print("Command:", " ".join(command),flush=True)
            if not args.apply:
                print("PLAN ONLY: no transformations or checkpoint updates.")
                return 0
            artifact=ROOT/"dbt"/"target"/"run_results.json"
            # Remove stale run-results evidence; leave other dbt artifacts intact.
            artifact.unlink(missing_ok=True)
            subprocess.run(command,cwd=ROOT,check=True)
            print(f"Validated {validated_results(artifact)} dbt results.",flush=True)
            if code_fingerprint()!=code or read_registry(client,run_sql,BUCKET)!=before:
                raise RuntimeError("Registered data/code changed during dbt execution; checkpoint NOT advanced.")
            if read_checkpoints(client,run_sql)!=previous:
                raise RuntimeError("Checkpoint changed during execution; refusing to overwrite.")
            run_id=str(uuid4())
            commit_checkpoint(client,run_sql,before,code,run_id,previous)
            print(f"Validated checkpoint committed for all layers: {run_id}",flush=True)
            return 0
    except (OSError,ValueError,RuntimeError,TimeoutError,BotoCoreError,ClientError,subprocess.CalledProcessError) as error:
        print(f"ERROR: {error}. Check existing statement/run results before retrying.",file=sys.stderr)
        return 1

if __name__=="__main__":
    raise SystemExit(main())
