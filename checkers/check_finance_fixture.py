"""Local synthetic contract tests using SQLite, with a Redshift DATEDIFF shim.

No network, credentials, or real records. This is deliberately not a substitute
for dbt/Redshift compilation, type semantics, or full warehouse tests.
"""
from datetime import datetime
from pathlib import Path
import re
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
MODELS = ROOT / "dbt/models/intermediate/finance"
TESTS = ROOT / "dbt/tests"
db = sqlite3.connect(":memory:")
db.row_factory = sqlite3.Row


def datediff(unit, start, end):
    """Translate our one warehouse-specific time function for the fixture."""
    if start is None or end is None:
        return None
    assert unit == "second"
    return int((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds())


db.create_function("DATEDIFF", 3, datediff)


def execute_sql(path):
    """Replace only the ref/var syntax actually used in the pack."""
    sql = path.read_text()
    sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*var\('courier_max_ping_gap_seconds',\s*300\)\s*\}\}", "300", sql)
    sql = re.sub(r"DATEDIFF\(second,", "DATEDIFF('second',", sql, flags=re.I)
    assert "{{" not in sql
    return sql


def fixture(name, columns, rows):
    db.execute(f"CREATE TABLE {name} ({columns})")
    db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in rows[0])})", rows)


fixture("stg_orders",
        "order_id TEXT, courier_id TEXT, order_status TEXT, placed_at TEXT, delivered_at TEXT, cancelled_at TEXT, updated_at TEXT, total_amount NUMERIC",
        [
            ("A", "C1", "delivered", "2026-10-01 10:00:00", "2026-10-01 10:30:00", None, "2026-10-01 10:30:00", 38),
            ("B", "C1", "cancelled", "2026-10-01 11:00:00", None, "2026-10-01 11:30:00", "2026-10-01 11:30:00", 38),
            ("C", "C2", "delivered", "2026-10-01 12:00:00", "2026-10-01 12:30:00", None, "2026-10-01 12:30:00", 38),
            ("D", None, "preparing", "2026-10-01 13:00:00", None, None, "2026-10-01 13:30:00", 38),
        ])

db.execute("""CREATE TABLE int_order_reconciliation AS
SELECT *, 'match_within_cent' AS payment_reconciliation_status,
    CASE WHEN order_id = 'C' THEN 2 ELSE 1 END AS succeeded_payment_count,
    'unique_candidate' AS contract_match_status, 20 AS commission_pct,
    'match_within_cent' AS item_reconciliation_status,
    40 AS subtotal_amount, 6 AS discount_amount, 4 AS delivery_fee,
    CASE WHEN order_id = 'A' THEN 2 WHEN order_id = 'B' THEN 3 ELSE 0 END AS approved_refund_amount,
    CASE WHEN order_id = 'A' THEN 1 ELSE 0 END AS pending_refund_amount
FROM stg_orders""")

fixture("stg_courier_shifts_incentives",
        "shift_id TEXT, courier_id TEXT, city TEXT, vehicle_type TEXT, shift_start_ts TEXT, shift_end_ts TEXT, base_hourly_rate NUMERIC, peak_bonus_per_order NUMERIC",
        [
            ("S1", "C1", "X", "bike", "2026-10-01 10:00:00", "2026-10-01 12:00:00", 12, 2),
            ("S2", "C2", "X", "bike", "2026-10-01 12:00:00", "2026-10-01 14:00:00", 12, 2),
            ("S3", "C2", "X", "bike", "2026-10-01 12:00:00", "2026-10-01 13:00:00", 12, 2),
        ])

fixture("stg_driver_gps_pings",
        "courier_id TEXT, order_id TEXT, ping_timestamp TEXT",
        [
            ("C1", "A", "2026-10-01 10:05:00"),
            ("C1", "A", "2026-10-01 10:10:00"),
            ("C1", "A", "2026-10-01 10:20:00"),  # Too long; not allocated
            ("C1", "B", "2026-10-01 11:05:00"),
            ("C1", "B", "2026-10-01 11:10:00"),
            ("C1", "B", "2026-10-01 11:15:00"),  # Simultaneous observations conflict
            ("C1", "A", "2026-10-01 11:15:00"),
            ("C2", "C", "2026-10-01 12:05:00"),
            ("C2", "C", "2026-10-01 12:10:00"),  # Two overlapping shifts
        ])

fixture("stg_support_refunds_disputes",
        "ticket_id TEXT, order_id TEXT, created_at TEXT, status TEXT, reason TEXT, refund_amount NUMERIC",
        [
            ("T1", "A", "2026-10-01 14:00:00", "approved", "late", 2),
            ("T2", "B", "2026-10-01 14:00:00", "approved", "cancelled", 3),
            ("T3", "ORPHAN", "2026-10-01 14:00:00", "approved", "other", 6),
            ("T4", "A", "2026-10-01 14:00:00", "pending", "other", 1),
            ("T5", "ORPHAN2", "2026-10-01 14:00:00", "pending", "other", 7),
        ])

order = [
    "int_order_revenue", "int_courier_shift_costs", "int_courier_order_cost_segments",
    "int_courier_order_costs", "int_courier_capacity_costs", "int_order_profitability",
    "int_unreconciled_refund_costs", "int_business_contribution_summary",
]
for model in order:
    db.execute(f"CREATE TABLE {model} AS " + execute_sql(MODELS / f"{model}.sql"))

rows = {row["order_id"]: row for row in db.execute("SELECT * FROM int_order_profitability")}
assert len(rows) == 4
assert abs(rows["A"]["platform_revenue"] - 10.8) < 1e-6
assert abs(rows["A"]["restaurant_food_proceeds"] - 27.2) < 1e-6
assert abs(rows["A"]["observed_courier_base_cost"] - 1) < 1e-6
assert abs(rows["A"]["contribution_after_known_direct_costs"] - 7.8) < 1e-6
assert rows["B"]["platform_revenue"] == 0
assert abs(rows["B"]["observed_courier_base_cost"] - 1) < 1e-6
assert abs(rows["B"]["contribution_after_known_direct_costs"] + 4) < 1e-6
assert rows["C"]["platform_revenue"] is None  # duplicate success exception
assert rows["C"]["observed_courier_base_cost"] is None  # overlap unresolved
assert rows["D"]["observed_courier_base_cost"] is None  # not proof of zero actual cost
summary = db.execute("SELECT * FROM int_business_contribution_summary").fetchone()
assert summary["unmatched_approved_refund_cost"] == 6
assert summary["unmatched_pending_exposure"] == 7
assert abs(summary["known_scheduled_base_cost"] - 60) < 1e-6
assert abs(summary["allocated_base_cost"] - 2) < 1e-6
assert abs(summary["unallocated_capacity_cost"] - 58) < 1e-6
assert abs(summary["estimated_contribution_after_known_capacity_and_refunds"] - (10.8 - 5 - 6 - 60)) < 1e-6

for path in sorted(TESTS.glob("assert_finance_*.sql")) + [TESTS / "assert_unique_courier_cost_segments.sql"]:
    rows = db.execute(execute_sql(path)).fetchall()
    assert not rows, (path.name, [dict(r) for r in rows])
    print(f"PASS {path.name}")

print("PASS: 8 models, delivered/cancelled/open orders, ambiguous shift, long GPS gap, simultaneous GPS conflict, matched/orphan refunds, and contribution conservation.")
