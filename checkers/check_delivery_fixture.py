"""Offline test with synthetic records and SQLite equivalents for Redshift functions.

Exercises chronology, cancellation, benchmark leakage/fallback, order/shift grain,
hour boundary proration and coverage. It does not validate Redshift SQL dialect.
"""
from datetime import datetime, timedelta
from pathlib import Path
import math
import re
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
MODELS = ROOT / "dbt/models/intermediate/operations"
TESTS = ROOT / "dbt/tests"
db = sqlite3.connect(":memory:")
db.row_factory = sqlite3.Row


def date_trunc(unit, raw):
    if raw is None:
        return None
    t = datetime.fromisoformat(raw)
    if unit == 'hour':
        t = t.replace(minute=0, second=0, microsecond=0)
    elif unit == 'week':
        t = (t - timedelta(days=t.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        raise ValueError(unit)
    return t.isoformat(sep=' ')


def dateadd(unit, amount, raw):
    if raw is None:
        return None
    t = datetime.fromisoformat(raw)
    return (t + timedelta(**{ {'day':'days','hour':'hours'}[unit]: amount })).isoformat(sep=' ')


def datediff(unit, start, end):
    if start is None or end is None:
        return None
    assert unit == 'second'
    return int((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds())


class Percentile:
    def __init__(self):
        self.values = []
        self.p = None

    def step(self, v, p):
        if v is not None:
            self.values.append(float(v))
            self.p = p

    def finalize(self):
        if not self.values:
            return None
        values = sorted(self.values)
        index = self.p * (len(values) - 1)
        lo, hi = math.floor(index), math.ceil(index)
        return values[lo] + (index - lo) * (values[hi] - values[lo])


db.create_function("DATE_TRUNC", 2, date_trunc)
db.create_function("DATEADD", 3, dateadd)
db.create_function("DATEDIFF", 3, datediff)
db.create_function("HOUR_OF", 1, lambda t: datetime.fromisoformat(t).hour if t else None)
db.create_function("GREATEST", -1, lambda *xs: max(xs))
db.create_function("LEAST", -1, lambda *xs: min(xs))
for name, f in [('SIN',math.sin),('COS',math.cos),('ACOS',math.acos),('RADIANS',math.radians)]:
    db.create_function(name, 1, f)
db.create_aggregate('PERCENTILE_FIXTURE', 2, Percentile)


def sql(path):
    s = path.read_text()
    s = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", s)
    # Use 2 sample minimum for the small fixture only; warehouse default is 20.
    s = re.sub(r"\{\{\s*var\('delivery_benchmark_min_samples',\s*20\)\s*\}\}", "2", s)
    s = re.sub(r"EXTRACT\(hour FROM ([^)]+)\)", r"HOUR_OF(\1)", s, flags=re.I)
    s = re.sub(r"(DATEADD|DATEDIFF)\((day|hour|second),", r"\1('\2',", s, flags=re.I)
    s = re.sub(r"PERCENTILE_CONT\((0\.\d+)\) WITHIN GROUP \(ORDER BY metric_seconds\)", r"PERCENTILE_FIXTURE(metric_seconds,\1)", s)
    assert '{{' not in s
    return s


def fixture(name, cols, data):
    db.execute(f'CREATE TABLE {name} ({cols})')
    db.executemany(f'INSERT INTO {name} VALUES ({",".join("?" for _ in data[0])})', data)


fixture('stg_restaurants', 'restaurant_id TEXT, city TEXT, cuisine_type TEXT, latitude REAL, longitude REAL, avg_prep_time_mins REAL',
        [('R1','City','Pizza',51.0,-1.0,15),('R2','City','Thai',51.0,-1.0,15)])
rows=[]
def order(key, day, rest='R1', status='delivered', p='10:00:00', prep='10:05:00', pickup='10:15:00', delivered='10:25:00', cancelled=None, courier='C1'):
    def stamp(x):
        return f'2026-10-{day:02d} {x}' if x else None
    rows.append((key,'U',rest,courier,status,stamp(p),stamp(prep),stamp(pickup),stamp(delivered),stamp(cancelled),51.01,-1.0))
order('A',1)
order('B',2)
order('C',5,pickup='10:45:00',delivered='11:15:00')
order('D',5,rest='R2')
order('E',5,status='cancelled',pickup=None,delivered=None,cancelled='10:15:00')
order('F',5,prep='09:50:00')
order('G',5,p='11:00:00',prep='11:05:00',pickup='11:15:00',delivered='11:25:00',courier='C2')
fixture('stg_orders', 'order_id TEXT,user_id TEXT,restaurant_id TEXT,courier_id TEXT,order_status TEXT,placed_at TEXT,preparing_at TEXT,picked_up_at TEXT,delivered_at TEXT,cancelled_at TEXT,delivery_latitude REAL,delivery_longitude REAL', rows)
fixture('int_courier_shift_costs','shift_id TEXT,courier_id TEXT,city TEXT,shift_start_ts TEXT,shift_end_ts TEXT,scheduled_seconds INTEGER',[
    ('S1','C1','City','2026-10-05 10:30:00','2026-10-05 11:30:00',3600)
])
db.execute('CREATE TABLE int_courier_capacity_costs AS SELECT *, 0 AS overlapping_shift_count FROM int_courier_shift_costs')
fixture('int_courier_order_cost_segments','order_id TEXT,segment_cost_status TEXT',[
    ('C','allocated'),('C','no_overlapping_shift'),('E','partial_or_invalid_shift')
])

names=['int_delivery_timings','int_delivery_stage_observations','int_delivery_benchmarks',
       'int_delivery_anomalies','int_order_shift_coverage','int_courier_coverage_hourly']
for name in names:
    db.execute(f'CREATE TABLE {name} AS ' + sql(MODELS / (name+'.sql')))

timing={r['order_id']:r for r in db.execute('SELECT * FROM int_delivery_timings')}
assert len(timing)==7
assert 1.0 < timing['C']['straight_line_distance_km'] < 1.2
assert timing['C']['preparing_to_pickup_seconds']==2400
assert timing['E']['cancellation_last_observed_stage']=='preparation_observed_before_cancellation'
assert timing['F']['chronology_valid']==0 and timing['F']['placed_to_delivery_seconds'] is None
anomalies={(r['order_id'],r['stage_name']):r for r in db.execute('SELECT * FROM int_delivery_anomalies')}
assert len(anomalies)==28
assert anomalies['A','placed_to_delivery']['benchmark_status']=='insufficient_history'
assert anomalies['C','preparing_to_pickup']['benchmark_scope']=='city_cuisine_distance_hour'
assert anomalies['C','preparing_to_pickup']['benchmark_status']=='above_historical_p90'
assert anomalies['C','preparing_to_pickup']['sample_count']==2
assert anomalies['C','preparing_to_pickup']['p90_seconds']==600
assert anomalies['D','placed_to_delivery']['benchmark_scope']=='city_hour'
assert anomalies['E','pickup_to_delivery']['benchmark_status']=='unmeasurable_stage'
assert anomalies['F','placed_to_delivery']['benchmark_status']=='unmeasurable_stage'
hour=db.execute("SELECT * FROM int_courier_coverage_hourly WHERE demand_hour='2026-10-05 10:00:00'").fetchone()
assert hour['placed_order_count']==4 and hour['scheduled_courier_seconds']==1800
assert hour['orders_per_scheduled_courier_hour']==8
coverage=db.execute("SELECT * FROM int_order_shift_coverage WHERE order_id='C'").fetchone()
assert coverage['shifts_at_placement']==0 and coverage['shifts_at_pickup']==1
assert coverage['allocated_segment_count']==1 and coverage['no_shift_segment_count']==1
for path in sorted(TESTS.glob('assert_delivery_*.sql')):
    failures=db.execute(sql(path)).fetchall()
    assert not failures,(path.name, [dict(f) for f in failures])
    print('PASS',path.name)
print('PASS: 6 operations models, 7 orders, 28 stage rows, benchmark fallback/no leakage, cancellation, shift coverage and half-hour capacity proration.')
