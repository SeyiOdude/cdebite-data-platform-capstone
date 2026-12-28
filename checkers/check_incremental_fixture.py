"""Offline test of installed version-aware staging and MERGE candidate semantics.

Uses SQLite for synthetic data; no Redshift connection or writes. It does not
execute the adapter's warehouse MERGE implementation.
"""
from pathlib import Path
import re
import sqlite3

ROOT=Path(__file__).resolve().parents[1]
db=sqlite3.connect(":memory:")
db.row_factory=sqlite3.Row

def stage_sql(name):
    sql=(ROOT/"dbt/models/staging"/f"stg_{name}.sql").read_text()
    return re.sub(r"\{\{\s*source\('(?:supabase|telemetry)',\s*'([^']+)'\)\s*\}\}",r"raw_\1",sql)

db.execute("""CREATE TABLE raw_orders
(order_id, user_id, restaurant_id, courier_id, promo_code, order_status, placed_at,
 preparing_at, picked_up_at, delivered_at, cancelled_at, updated_at, subtotal_amount,
 discount_amount, delivery_fee, total_amount, delivery_latitude, delivery_longitude)""")
rows=[
    ("A","U","R","C",None,"placed","2026-10-01",None,None,None,None,"2026-10-01",40,0,4,44,51,0),
    ("A","U","R","C",None,"delivered","2026-10-01",None,None,"2026-10-02",None,"2026-10-02",40,0,4,44,51,0),
    ("B","U","R","C",None,"placed","2026-10-01",None,None,None,None,"2026-10-01",20,0,4,24,51,0),
    ("B","U","R","C",None,"cancelled","2026-10-01",None,None,None,"2026-10-01","2026-10-01",20,0,4,24,51,0)
]
db.executemany("INSERT INTO raw_orders VALUES ("+",".join("?" for x in rows[0])+")",rows+[rows[1]])
staged=db.execute(stage_sql("orders")).fetchall()
assert len([r for r in staged if r["order_id"]=="A"])==1
assert next(r for r in staged if r["order_id"]=="A")["order_status"]=="delivered"
# A true tied latest conflict survives, so generic unique tests fail rather than guessing.
assert len([r for r in staged if r["order_id"]=="B"])==2

db.execute("""CREATE TABLE raw_app_events (event_id,session_id,user_id,order_id,restaurant_id,promo_code,
event_name,event_timestamp,ingested_at,device_platform,app_version,city,event_properties)""")
r=("E","S","U",None,None,None,"app_opened","2026-10-01 10:00:00","2026-10-01 10:01:00","web","1","City","{}")
late=list(r);late[8]="2026-10-03 10:00:00"
db.executemany("INSERT INTO raw_app_events VALUES ("+",".join("?" for x in r)+")",[r,late])
event=db.execute(stage_sql("app_events")).fetchone()
assert event["receipt_count"]==2 and event["ingested_at"]==r[8] and event["last_ingested_at"]==late[8]

# Check the installed pilots use the reviewed delta structure and stable keys.
for name,key in [("fact_orders","order_id"),("fact_payment_attempts","payment_id"),("fact_customer_sessions","customer_session_key")]:
    s=(ROOT/"dbt/models/marts/facts"/f"{name}.sql").read_text()
    assert "incremental_strategy='merge'" in s and f"unique_key='{key}'" in s
    assert "adapter.get_columns_in_relation(this)" in s and "{% if is_incremental() %}" in s
    assert f"ON candidate_rows.{key} = previous_rows.{key}" in s
    assert "candidate_rows.{{ col }} IS NULL AND previous_rows.{{ col }} IS NOT NULL" in s
    assert "candidate_rows.{{ col }} IS NOT NULL AND previous_rows.{{ col }} IS NULL" in s

# Deliberately put the previous relation in a different physical column order.
# Compare fields by name, covering new keys, changed values, and both NULL transitions.
db.execute("CREATE TABLE current_fact(status TEXT, id TEXT, amount NUMERIC)")
db.execute("CREATE TABLE full_candidate(id TEXT, amount NUMERIC, status TEXT)")
db.executemany("INSERT INTO current_fact VALUES (?,?,?)",[(None,"A",1),("old","B",2),("same","D",None),("x","E",9),(None,"F",5)])
db.executemany("INSERT INTO full_candidate VALUES (?,?,?)",[("A",1,None),("B",2,"new"),("C",3,"new"),("D",None,"same"),("E",None,"x"),("F",5,"filled")])
conditions = ["p.id IS NULL"]
for col in ("status","id","amount"):
    conditions.append(f"(c.{col} <> p.{col} OR (c.{col} IS NULL AND p.{col} IS NOT NULL) OR (c.{col} IS NOT NULL AND p.{col} IS NULL))")
delta_sql="SELECT c.* FROM full_candidate c LEFT JOIN current_fact p ON c.id=p.id WHERE "+" OR ".join(conditions)
delta=[tuple(x) for x in db.execute(delta_sql)]
assert set(delta)=={("B",2,"new"),("C",3,"new"),("E",None,"x"),("F",5,"filled")}
# Simulate applying the candidate delta, then replay exactly the same rows.
for key,amount,status in delta:
    db.execute("DELETE FROM current_fact WHERE id=?",(key,))
    db.execute("INSERT INTO current_fact(status,id,amount) VALUES (?,?,?)",(status,key,amount))
assert not db.execute(delta_sql).fetchall()
print("PASS: version-aware staging, receipt conservation, reordered columns, null-safe updates and empty replay delta.")
