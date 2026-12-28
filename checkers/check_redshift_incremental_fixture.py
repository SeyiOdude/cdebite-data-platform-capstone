"""Run an isolated live test of the installed CDEBite staging and MERGE SQL.

Default: generate a temporary dbt fixture project offline. --apply is explicitly
required for warehouse work. Only a newly created, random fixture schema is
written. Never use the dev mart schema, raw schemas or control.loaded_files.
"""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
PILOTS = ("fact_orders", "fact_payment_attempts", "fact_customer_sessions")
COPIED = ("stg_orders", "stg_payments", "stg_app_events", "int_customer_sessions",
          "int_session_funnel", *PILOTS)
SOURCE_MAP = {("supabase", "orders"): "fixture_orders",
              ("supabase", "payments"): "fixture_payments",
              ("telemetry", "app_events"): "fixture_app_events"}
SOURCE_RE = re.compile(r"\{\{\s*source\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*\}\}")
V = "VARCHAR(80)"
T = "TIMESTAMP"
N = "DECIMAL(18,4)"
I = "INTEGER"
D = "DATE"


def ref(name):
    return "{{ ref('" + name + "') }}"


def expression(value, typ):
    """All fixture data is fixed in this script, not user input."""
    if value is None:
        literal = "NULL"
    elif isinstance(value, str):
        literal = "'" + value.replace("'", "''") + "'"
    else:
        literal = str(value)
    return f"CAST({literal} AS {typ})"


def typed_rows(columns, first, additions):
    """Stable types in both batches; batch 2 appends, never replaces history."""
    def row(values):
        assert len(values) == len(columns)
        return "SELECT " + ",\n    ".join(
            f"{expression(v, t)} AS {n}" for (n, t), v in zip(columns, values)
        )
    return "\nUNION ALL\n".join(map(row, first)) + (
        "\n{% if var('fixture_batch', 1) == 2 %}\nUNION ALL\n"
        + "\nUNION ALL\n".join(map(row, additions)) + "\n{% endif %}\n"
    )


def find_model(root, name):
    matches = list((root / "dbt/models").rglob(name + ".sql"))
    if len(matches) != 1:
        raise RuntimeError(f"Expected one installed model for {name}: {matches}")
    return matches[0].read_text()


def adapt(sql):
    # Redirect only the three known source references to fixture-owned models.
    # Keep all staging transformations and all three MERGE statements intact.
    sql = SOURCE_RE.sub(lambda m: ref(SOURCE_MAP[(m[1], m[2])]), sql)
    if re.search(r"\bsource\s*\(", sql):
        raise RuntimeError("Unmapped source reference in isolated fixture")
    return sql


def make_project(root, path, schema):
    if not re.fullmatch(r"cdebite_inc_fixture_[a-f0-9]{12}", schema):
        raise RuntimeError("Unsafe fixture schema")
    for folder in ("models", "tests", "macros"):
        (path / folder).mkdir()
    def write(name, content):
        (path / name).write_text(content.strip() + "\n")
    write("dbt_project.yml", """
name: cdebite_incremental_fixture
version: '1.0.0'
config-version: 2
profile: cdebite_incremental_fixture
model-paths: ["models"]
test-paths: ["tests"]
macro-paths: ["macros"]
models:
  cdebite_incremental_fixture:
    +materialized: table
""")
    write("profiles.yml", """
cdebite_incremental_fixture:
  target: fixture
  outputs:
    fixture:
      type: redshift
      method: database
      host: "{{ env_var('DBT_REDSHIFT_HOST') }}"
      port: "{{ env_var('DBT_REDSHIFT_PORT') | int }}"
      dbname: cdebite
      user: "{{ env_var('DBT_REDSHIFT_USER') }}"
      password: "{{ env_var('DBT_ENV_SECRET_REDSHIFT_PASSWORD') }}"
      schema: """ + schema + """
      threads: 1
      sslmode: verify-full
      connect_timeout: 120
""")
    # Create explicitly (not IF NOT EXISTS) so cleanup cannot drop a
    # pre-existing schema. Cleanup only follows confirmed creation.
    write("macros/fixture_schema.sql", """
{% macro fixture_create_schema() %}
  {% if target.schema != '__FIXTURE_SCHEMA__' %}
    {{ exceptions.raise_compiler_error('Invalid fixture schema') }}
  {% endif %}
  {% call statement('fixture_create', auto_begin=True) %}
    CREATE SCHEMA {{ adapter.quote(target.schema) }}
  {% endcall %}
  {% do adapter.commit() %}
{% endmacro %}
{% macro fixture_drop_schema() %}
  {% if target.schema != '__FIXTURE_SCHEMA__' %}
    {{ exceptions.raise_compiler_error('Invalid fixture schema') }}
  {% endif %}
  {% call statement('fixture_drop', auto_begin=True) %}
    DROP SCHEMA {{ adapter.quote(target.schema) }} CASCADE
  {% endcall %}
  {% do adapter.commit() %}
{% endmacro %}
""".replace("__FIXTURE_SCHEMA__", schema))
    order_cols = [(x,V) for x in ("order_id","user_id","restaurant_id","courier_id","promo_code","order_status")]
    order_cols += [(x,T) for x in ("placed_at","preparing_at","picked_up_at","delivered_at","cancelled_at","updated_at")]
    order_cols += [(x,N) for x in ("subtotal_amount","discount_amount","delivery_fee","total_amount","delivery_latitude","delivery_longitude")]
    a = ("FIX_A","FIX_U1","FIX_R","FIX_C",None,"placed","2026-10-01 10:05:00",
         None,None,None,None,"2026-10-01 10:05:00",20,0,4,24,51,0)
    a_new = ("FIX_A","FIX_U1","FIX_R","FIX_C",None,"delivered","2026-10-01 10:05:00",
             "2026-10-01 10:06:00","2026-10-01 10:15:00","2026-10-01 10:25:00",None,
             "2026-10-01 10:25:00",40,0,4,44,51,0)
    b = ("FIX_B","FIX_U2","FIX_R","FIX_C",None,"placed","2026-10-01 11:05:00",
         None,None,None,None,"2026-10-01 11:05:00",30,0,4,34,51,0)
    write("models/fixture_orders.sql", typed_rows(order_cols,[a],[a_new,a,a_new,b]))

    payment_cols = [("payment_id",V),("order_id",V),("attempt_number",I),("payment_method",V),
                    ("payment_status",V),("currency",V),("amount",N),("provider_txn_ref",V),
                    ("created_at",T),("updated_at",T)]
    p0 = ("FIX_P0","FIX_A",1,"card","failed","GBP",24,"FIX_TX0","2026-10-01 10:05:01","2026-10-01 10:05:02")
    p1 = ("FIX_P1","FIX_A",2,"card","pending","GBP",44,"FIX_TX1","2026-10-01 10:05:03","2026-10-01 10:05:03")
    p1_new = (*p1[:4],"succeeded",*p1[5:9],"2026-10-01 10:25:00")
    p2 = ("FIX_P2","FIX_B",1,"card","succeeded","GBP",34,"FIX_TX2","2026-10-01 11:05:00","2026-10-01 11:05:01")
    write("models/fixture_payments.sql",typed_rows(payment_cols,[p0,p1],[p1_new,p1,p2]))

    event_cols = [(x,V) for x in ("event_id","session_id","user_id","order_id","restaurant_id","promo_code","event_name")]
    event_cols += [("event_timestamp",T),("ingested_at",T)]
    event_cols += [(x,V) for x in ("device_platform","app_version","city","event_properties")]
    def event(eid, user, name, time, receipt, order=None):
        return (eid,"FIX_SESSION",user,order,"FIX_R",None,name,time,receipt,"web","1","Leeds","{}")
    open_event = event("FIX_E1","FIX_U1","app_opened","2026-10-01 10:00:00","2026-10-01 10:00:01")
    first = [open_event,
        event("FIX_E2","FIX_U1","restaurant_viewed","2026-10-01 10:01:00","2026-10-01 10:01:01"),
        event("FIX_E4","FIX_U1","checkout_started","2026-10-01 10:03:00","2026-10-01 10:03:01"),
        event("FIX_E5","FIX_U1","order_placed","2026-10-01 10:05:00","2026-10-01 10:05:01","FIX_A")]
    added = [event("FIX_E3","FIX_U1","item_added","2026-10-01 10:02:00","2026-10-03 12:00:00"),
        (*open_event[:8],"2026-10-03 12:01:00",*open_event[9:]),
        event("FIX_E6","FIX_U2","app_opened","2026-10-01 11:00:00","2026-10-03 12:02:00")]
    write("models/fixture_app_events.sql",typed_rows(event_cols,first,added))

    # The production finance, delivery, marketing history, and shift layers are
    # intentionally stubbed: this fixture exercises the real fact MERGE logic,
    # not a second full business model build. Values not under test are typed NULL.
    direct = ["order_id","user_id","restaurant_id","courier_id","placed_at","delivered_at",
              "cancelled_at","order_status","subtotal_amount","discount_amount","delivery_fee","total_amount"]
    p_nulls = {**{x:V for x in ("contract_id","item_reconciliation_status","payment_reconciliation_status",
                "contract_match_status","revenue_status","order_cost_status","contribution_basis")},
              **{x:I for x in ("item_line_count","item_quantity","payment_attempt_count","succeeded_payment_count",
                "failed_payment_count","support_ticket_count","observed_order_seconds","allocated_seconds")},
              **{x:N for x in ("item_line_total","recorded_succeeded_amount","approved_refund_amount",
                "pending_refund_amount","commission_pct","commissionable_food_amount","commission_revenue",
                "delivery_fee_revenue","restaurant_food_proceeds","platform_revenue","observed_courier_base_cost",
                "candidate_peak_bonus_rate","contribution_before_courier_cost","contribution_after_known_direct_costs")}}
    write("models/int_order_profitability.sql", "SELECT " + ", ".join(direct) +
          ", CAST(placed_at AS DATE) AS order_date, CAST('GBP' AS VARCHAR(3)) AS payment_currency,\n" +
          ",\n".join(f"CAST(NULL AS {typ}) AS {col}" for col,typ in p_nulls.items()) +
          "\nFROM " + ref("stg_orders"))
    def empty_stub(name, types):
        write("models/"+name+".sql", "SELECT order_id, " +
              ", ".join(f"CAST(NULL AS {typ}) AS {col}" for col,typ in types.items()) +
              " FROM " + ref("stg_orders") + " WHERE 1=0")
    empty_stub("int_delivery_timings", {**{x:V for x in ("city_key","cuisine_key","cancellation_last_observed_stage",
               "promised_sla_status","preparation_collection_split_status")}, "chronology_valid":"BOOLEAN",
               "straight_line_distance_km":N, **{x:I for x in ("placed_to_preparing_seconds","preparing_to_pickup_seconds",
               "pickup_to_delivery_seconds","placed_to_delivery_seconds","placed_to_cancellation_seconds")}})
    empty_stub("int_customer_order_history", {"attributed_campaign_promo_id":V,"purchase_status":V,
               "is_qualifying_purchase":"BOOLEAN","purchase_sequence":I,"attribution_status":V})
    empty_stub("int_order_shift_coverage", {"pickup_coverage_status":V})

    for name in COPIED:
        sql = adapt(find_model(root,name))
        if name in PILOTS and not all(t in sql for t in ("incremental_strategy='merge'","is_incremental()","adapter.get_columns_in_relation(this)","AS previous_rows")):
            raise RuntimeError(f"{name} lacks the reviewed MERGE pattern")
        write("models/"+name+".sql",sql)
    for name in ("assert_incremental_fact_key_sets","assert_app_event_receipt_conservation"):
        write("tests/"+name+".sql",adapt((root/"dbt/tests"/(name+".sql")).read_text()))

    # Singular tests fail on a missing expected record, duplicate grain, wrong
    # correction, incorrect late-event sequencing, or loss of failed retries.
    write("tests/assert_fixture_expected.sql", """
{% set changed = var('fixture_batch', 1) == 2 %}
SELECT 'order_count_or_duplicate' AS failure
WHERE (SELECT COUNT(*) FROM {{ ref('fact_orders') }}) <> {{ 2 if changed else 1 }}
   OR (SELECT COUNT(DISTINCT order_id) FROM {{ ref('fact_orders') }}) <> {{ 2 if changed else 1 }}
UNION ALL SELECT 'order_update'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_orders') }} WHERE order_id='FIX_A'
  AND total_amount={{44 if changed else 24}}
  AND order_status='{{ "delivered" if changed else "placed" }}'
  AND delivered_at IS {{ "NOT NULL" if changed else "NULL" }}) <> 1
UNION ALL SELECT 'new_order'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_orders') }} WHERE order_id='FIX_B' AND total_amount=34) <> {{1 if changed else 0}}
UNION ALL SELECT 'payment_count_or_duplicate'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_payment_attempts') }}) <> {{3 if changed else 2}}
   OR (SELECT COUNT(DISTINCT payment_id) FROM {{ ref('fact_payment_attempts') }}) <> {{3 if changed else 2}}
UNION ALL SELECT 'payment_update'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_payment_attempts') }} WHERE payment_id='FIX_P1'
  AND payment_status='{{ "succeeded" if changed else "pending" }}'
  AND recorded_succeeded_amount={{44 if changed else 0}}) <> 1
UNION ALL SELECT 'failed_retry_lost'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_payment_attempts') }} WHERE payment_id='FIX_P0' AND failed_attempt_count=1) <> 1
UNION ALL SELECT 'new_payment'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_payment_attempts') }} WHERE payment_id='FIX_P2' AND recorded_succeeded_amount=34) <> {{1 if changed else 0}}
UNION ALL SELECT 'session_count_or_duplicate'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_customer_sessions') }}) <> {{2 if changed else 1}}
   OR (SELECT COUNT(DISTINCT customer_session_key) FROM {{ ref('fact_customer_sessions') }}) <> {{2 if changed else 1}}
UNION ALL SELECT 'late_event_funnel'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_customer_sessions') }} WHERE user_id='FIX_U1' AND session_id='FIX_SESSION'
  AND event_count={{5 if changed else 4}}
  AND funnel_status='{{ "ordered_with_transaction_link" if changed else "order_event_without_complete_sequence" }}'
  AND linked_transaction_order_count={{1 if changed else 0}}) <> 1
UNION ALL SELECT 'distinct_customer_same_session'
WHERE (SELECT COUNT(*) FROM {{ ref('fact_customer_sessions') }} WHERE user_id='FIX_U2' AND session_id='FIX_SESSION'
  AND event_count=1 AND funnel_status='observed_stop_after_open') <> {{1 if changed else 0}}
UNION ALL SELECT 'event_receipt_history'
WHERE (SELECT COUNT(*) FROM {{ ref('stg_app_events') }} WHERE event_id='FIX_E1'
  AND receipt_count={{2 if changed else 1}}
  AND ingested_at=CAST('2026-10-01 10:00:01' AS TIMESTAMP)
  AND last_ingested_at=CAST('{{"2026-10-03 12:01:00" if changed else "2026-10-01 10:00:01"}}' AS TIMESTAMP)) <> 1
""")
    # Ensure the self-contained graph never references an installed warehouse schema.
    model_names = {p.stem for p in (path/"models").glob("*.sql")}
    for file in [*(path/"models").glob("*.sql"),*(path/"tests").glob("*.sql")]:
        sql=file.read_text()
        for name in re.findall(r"\bref\(\s*'([^']+)'\s*\)",sql):
            if name not in model_names:
                raise RuntimeError(f"Unmapped reference {name} in {file.name}")
        if re.search(r"\b(?:raw_|control\.|dbt_dev_)",sql,re.I):
            # The actual app staging uses raw_event as a local table alias.
            if re.search(r"\b(?:control\.|dbt_dev_)",sql,re.I):
                raise RuntimeError(f"Business schema reference in {file.name}")
    return model_names


def live(project, schema):
    from cdebite.warehouse.run_dbt import dbt_environment
    executable=shutil.which("dbt")
    if not executable:
        raise RuntimeError("dbt not found; use uv run")
    env=dbt_environment()  # same AWS account guard, temporary credentials and TLS tunnel
    env.update({"DBT_SEND_ANONYMOUS_USAGE_STATS":"false"})
    command=[executable,"--log-level-file","debug","--log-format-file","text"]
    common=["--project-dir",str(project),"--profiles-dir",str(project),"--target","fixture",
            "--log-path",str(project/"logs"),"--target-path",str(project/"target")]
    def run(*args):
        subprocess.run(command+list(args)+common,cwd=project,env=env,check=True)
    created=False
    try:
        run("run-operation","fixture_create_schema")
        created=True
        for batch,label in [(1,"baseline"),(2,"changed"),(2,"unchanged replay")]:
            print(f"=== {label}: batch {batch} ===",flush=True)
            logfile=project/"logs/dbt.log"
            old=logfile.stat().st_size if logfile.exists() else 0
            try:
                run("build","--threads","1","--vars",json.dumps({"fixture_batch":batch}))
            except subprocess.CalledProcessError:
                artifact=project/"target/run_results.json"
                if artifact.exists():
                    shutil.copy2(artifact,project/f"failed_{label.replace(' ','_')}.json")
                print(f"Fixture failed during {label}; evidence: {project}",flush=True)
                raise
            result=json.loads((project/"target/run_results.json").read_text())
            nodes=result["results"]
            if len(nodes)!=18 or any(r["status"] not in ("success","pass") for r in nodes):
                raise RuntimeError("Fixture did not validate all 15 models and 3 tests")
            shutil.copy2(project/"target/run_results.json",project/f"results_{label.replace(' ','_')}.json")
            if batch==2:
                with logfile.open("rb") as f:
                    f.seek(old)
                    log=f.read().decode(errors="replace")
                for name in PILOTS:
                    pattern=r'\bmerge\s+into\s+(?:"[^"]+"\.|[\w]+\.)*"?'+name+r'"?(?=\s|$)'
                    if not re.search(pattern,log,re.I):
                        raise RuntimeError(f"No MERGE SQL observed in dbt debug log for {name}")
            print(f"PASS: {label}",flush=True)
    finally:
        if created:
            print(f"Cleaning up only the newly created fixture schema: {schema}",flush=True)
            try:
                run("run-operation","fixture_drop_schema")
            except Exception as exc:
                print(f"Cleanup not confirmed for {schema}: {exc}",flush=True)
                raise
    print("PASS: isolated Redshift baseline, real MERGE inserts/updates, late events, receipt deduplication and unchanged replay.")
    print(f"Local evidence: {project}")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--apply",action="store_true",help="Run the isolated live fixture (uses Redshift compute)")
    args=ap.parse_args()
    schema="cdebite_inc_fixture_"+uuid.uuid4().hex[:12]
    path=Path(tempfile.mkdtemp(prefix="cdebite_incremental_fixture_"))
    models=make_project(ROOT,path,schema)
    print(f"Fixture project: {path}\nIsolated schema: {schema}\nModels: {len(models)}",flush=True)
    if not args.apply:
        print("PREPARE ONLY: no AWS calls and no warehouse changes.")
        return
    live(path,schema)

if __name__=="__main__":
    main()
