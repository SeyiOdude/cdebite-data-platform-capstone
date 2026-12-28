"""Synthetic offline dimensional/aggregation check.
SQLite function substitutes are not Redshift compilation or integration tests.
"""
from datetime import datetime,timedelta
from pathlib import Path
import hashlib
import re
import sqlite3
from jinja2 import Environment, StrictUndefined

ROOT=Path(__file__).resolve().parents[1]
MODELS=ROOT/'dbt/models/marts'
TESTS=ROOT/'dbt/tests'
db=sqlite3.connect(':memory:')
db.row_factory=sqlite3.Row

def dateadd(unit,n,s):
    return (datetime.fromisoformat(s)+timedelta(days=int(n))).isoformat(sep=' ') if s else None

def datediff(unit,a,b):
    return (datetime.fromisoformat(b)-datetime.fromisoformat(a)).days if a and b else None

def datetrunc(unit,s):
    if not s:return None
    t=datetime.fromisoformat(s)
    if unit=='week':t=t-timedelta(days=t.weekday())
    if unit=='month':t=t.replace(day=1)
    return t.isoformat(sep=' ')

def extract(unit,s):
    t=datetime.fromisoformat(s)
    return {'year':t.year,'quarter':(t.month-1)//3+1,'month':t.month,'day':t.day,'dow':(t.weekday()+1)%7}[unit]
db.create_function('DATEADD',3,dateadd)
db.create_function('DATEDIFF',3,datediff)
db.create_function('DATE_TRUNC',2,datetrunc)
db.create_function('EXTRACT_PART',2,extract)
db.create_function('TO_CHAR',2,lambda s,fmt:s.replace('-','')[:8])
db.create_function('MD5',1,lambda s:hashlib.md5(s.encode()).hexdigest() if s is not None else None)
def sql(path):
    # Resolve dbt references to local SQLite fixture tables.
    def fixture_ref(name):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise ValueError(f"Unsupported fixture reference: {name}")
        return name

    # Render the initial-build branch.
    # Actual incremental MERGE behaviour is tested separately.
    env = Environment(undefined=StrictUndefined)

    x = env.from_string(path.read_text()).render(
        ref=fixture_ref,
        config=lambda **kwargs: "",
        is_incremental=lambda: False,
    )

    # Adapt Redshift-specific functions for SQLite.
    x = re.sub(r"(DATEADD|DATEDIFF)\(day,", r"\1('day',", x, flags=re.I)

    x = re.sub(
        r'EXTRACT\((\w+) FROM ([^)]+)\)',
        r"EXTRACT_PART('\1',\2)",
        x,
        flags=re.I,
    )

    x = re.sub(
        r'CAST\(([^()]+) AS DATE\)',
        r'date(\1)',
        x,
        flags=re.I,
    )

    x = re.sub(
        r'CAST\((DATE(?:ADD|_TRUNC)\([^()]+\)|MIN\([^()]+\)|MAX\([^()]+\)) AS DATE\)',
        r'date(\1)',
        x,
        flags=re.I,
    )

    # Fail if unresolved template expressions remain.
    assert '{{' not in x and '{%' not in x, path.name

    return x
def make(name,rows):
    keys=list(rows[0])
    assert all(list(r)==keys for r in rows)
    db.execute(f"CREATE TABLE {name} ({','.join(keys)})")
    db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for k in keys)})",[tuple(r.values()) for r in rows])

dt='2026-10-01 10:00:00'
day='2026-10-01'
end='2026-10-01 11:00:00'
nextday='2026-10-02 12:00:00'
make('stg_users',[dict(user_id='U',city='City',account_status='active',signup_at=dt)])
make('stg_restaurants',[dict(restaurant_id='R',restaurant_name='Test',city='City',cuisine_type='Pizza',is_active=True,avg_prep_time_mins=15,created_at=dt,updated_at=dt)])
make('stg_couriers',[dict(courier_id='C',city='City',vehicle_type='bike',created_at=dt)])
make('stg_marketing_campaigns_promos',[dict(campaign_promo_id='P',campaign_name='Promo',promo_code='X',target_city='City',discount_type='fixed_amount',discount_value=6,min_order_subtotal=10,start_date=day,end_date='2026-10-31')])
make('stg_restaurant_commission_contracts',[dict(contract_id='K',restaurant_id='R',effective_from=day,effective_to='2026-10-31',commission_pct=20,onboarding_fee=0)])
base_order=dict(order_id='O1',user_id='U',restaurant_id='R',courier_id='C',placed_at=dt,delivered_at=end,cancelled_at=None,total_amount=38)
order2=dict(base_order,order_id='O2',placed_at=nextday,delivered_at=None,cancelled_at=nextday,total_amount=10)
make('stg_orders',[base_order,order2])
make('stg_order_items',[dict(order_item_id='I1',order_id='O1',created_at=dt,item_name='Food A',item_category='meal',quantity=1,unit_price=20,line_total=20),
                        dict(order_item_id='I2',order_id='O1',created_at=dt,item_name='Food B',item_category='meal',quantity=1,unit_price=20,line_total=20)])
make('stg_payments',[dict(payment_id='P1',order_id='O1',created_at=dt,attempt_number=1,payment_method='card',payment_status='failed',currency='EUR',amount=38),
                     dict(payment_id='P2',order_id='O1',created_at=dt,attempt_number=2,payment_method='card',payment_status='succeeded',currency='EUR',amount=38)])
make('stg_support_refunds_disputes',[dict(ticket_id='T1',order_id='O1',created_at=end,status='approved',refund_amount=2),
                                   dict(ticket_id='T2',order_id='orphan',created_at=end,status='approved',refund_amount=6)])
make('stg_courier_shifts_incentives',[dict(shift_id='S1',city='City',shift_start_ts=dt,shift_end_ts=end)])
make('stg_app_events',[dict(city='City',event_timestamp=dt)])
p=dict(base_order,contract_id='K',order_date=day,order_status='delivered',payment_currency='EUR',subtotal_amount=40,discount_amount=6,delivery_fee=4,
       item_line_count=2,item_quantity=2,item_line_total=40,item_reconciliation_status='match_within_cent',payment_attempt_count=2,
       succeeded_payment_count=1,failed_payment_count=1,recorded_succeeded_amount=38,payment_reconciliation_status='match_within_cent',
       support_ticket_count=1,approved_refund_amount=2,pending_refund_amount=0,contract_match_status='unique_candidate',commission_pct=20,
       revenue_status='eligible',commissionable_food_amount=34,commission_revenue=6.8,delivery_fee_revenue=4,restaurant_food_proceeds=27.2,
       platform_revenue=10.8,observed_courier_base_cost=1,order_cost_status='observed_estimate_only',observed_order_seconds=300,allocated_seconds=300,
       candidate_peak_bonus_rate=None,contribution_before_courier_cost=8.8,contribution_after_known_direct_costs=7.8,
       contribution_basis='estimate')
p2=dict(p,order_id='O2',order_date='2026-10-02',placed_at=nextday,delivered_at=None,cancelled_at=nextday,total_amount=10,order_status='cancelled',
        revenue_status='not_delivered',platform_revenue=0,commission_revenue=0,delivery_fee_revenue=0,approved_refund_amount=0,
        observed_courier_base_cost=None,order_cost_status='no_allocated_observation',contribution_after_known_direct_costs=0)
make('int_order_profitability',[p,p2])
t=dict(order_id='O1',city_key='city',cuisine_key='pizza',chronology_valid=True,straight_line_distance_km=1,placed_to_preparing_seconds=300,
       preparing_to_pickup_seconds=900,pickup_to_delivery_seconds=2400,placed_to_delivery_seconds=3600,placed_to_cancellation_seconds=None,
       cancellation_last_observed_stage='not_cancelled',promised_sla_status='unavailable',preparation_collection_split_status='unavailable')
make('int_delivery_timings',[t,dict(t,order_id='O2',placed_to_delivery_seconds=None,cancellation_last_observed_stage='placement_only')])
make('int_customer_order_history',[dict(order_id='O1',attributed_campaign_promo_id='P',purchase_status='first_observed_purchase',is_qualifying_purchase=True,purchase_sequence=1,attribution_status='order_code_context_amount_match'),
                                   dict(order_id='O2',attributed_campaign_promo_id=None,purchase_status='not_qualifying_purchase',is_qualifying_purchase=False,purchase_sequence=None,attribution_status='no_code_no_discount')])
make('int_order_shift_coverage',[dict(order_id='O1',pickup_coverage_status='one_scheduled_shift_at_pickup'),dict(order_id='O2',pickup_coverage_status='pickup_not_valid_or_observed')])
make('int_courier_capacity_costs',[dict(shift_id='S1',courier_id='C',city='City',vehicle_type='bike',shift_start_ts=dt,shift_end_ts=end,
     base_hourly_rate=12,peak_bonus_per_order=2,scheduled_seconds=3600,scheduled_base_cost=12,shift_cost_status='estimated_from_schedule',
     overlapping_shift_count=0,allocated_seconds=300,allocated_base_cost=1,unallocated_seconds=3300,unallocated_capacity_cost=11,observed_allocation_ratio=1/12)])
stages=[]
for oid,status in [('O1','delivered'),('O2','cancelled')]:
    for name,dur in [('placed_to_preparing',300),('preparing_to_pickup',900),('pickup_to_delivery',2400),('placed_to_delivery',3600)]:
        stages.append(dict(order_id=oid,stage_name=name,order_status=status,duration_seconds=dur if oid=='O1' else None,
          chronology_valid=True,benchmark_week=day,benchmark_scope=None,sample_count=None,p50_seconds=None,p90_seconds=None,
          deviation_from_p50_seconds=None,benchmark_status='insufficient_history' if oid=='O1' else 'unmeasurable_stage'))
make('int_delivery_anomalies',stages)
make('int_session_funnel',[dict(user_id='U',session_id='SS',session_date=day,city_count=1,city_single='City',platform_group='web',first_event_at=dt,
    last_event_at=end,event_count=5,missing_timestamp_events=0,observed_session_seconds=3600,opened_at=dt,viewed_at=dt,
    added_at=dt,checkout_at=dt,order_event_at=end,verified_order_event_at=end,linked_transaction_order_count=1,
    open_to_order_elapsed_seconds=3600,funnel_status='ordered_with_transaction_link')])
make('int_customer_campaign_participation',[dict(user_id='U',campaign_promo_id='P',index_order_id='O1',first_campaign_purchase_at=dt,cohort_date=day,
    customer_type='first_observed_purchase',observed_campaign_purchase_count=1,last_observed_order_at=nextday,followup_window_end='2026-10-31 10:00:00',
    observed_repeat_order_count=0,discounted_repeat_order_count=0,non_discounted_repeat_order_count=0,unknown_discount_repeat_order_count=0,
    has_full_30_day_window=False,observed_repeat_customer=False,observed_non_discounted_repeat_customer=False)])
make('int_courier_coverage_hourly',[dict(city_key='city',demand_hour=dt,placed_order_count=1,cancelled_order_count=0,scheduled_courier_count=1,
    matched_shift_count=1,overlap_flagged_shift_count=0,scheduled_courier_seconds=3600,scheduled_courier_hours=1,
    orders_per_scheduled_courier_hour=1,hourly_coverage_status='scheduled_capacity_observed')])
make('int_business_contribution_summary',[dict(order_count=2,recognized_platform_revenue=10.8,known_scheduled_base_cost=12,matched_approved_refund_cost=2,
    unmatched_approved_refund_cost=6,estimated_contribution_after_known_capacity_and_refunds=-9.2)])
make('int_session_funnel_summary',[dict(summary_key='all_snapshot',distinct_customer_sessions=1,distinct_customers=1,verified_order_sessions=1,ordered_event_sessions=1),
    dict(summary_key='day:2026-10-01',distinct_customer_sessions=1,distinct_customers=1,verified_order_sessions=1,ordered_event_sessions=1)])

for scope in ('dimensions','facts','analytics'):
    files={f.stem:f for f in (MODELS/scope).glob('*.sql')}
    # Only the facts depend on fact_orders; remaining same-scope models are independent.
    for model in sorted(files,key=lambda x:(x!='fact_orders',x)):
        db.execute(f'CREATE TABLE {model} AS '+sql(files[model]))
assert db.execute('SELECT COUNT(*) FROM dim_date').fetchone()[0]==2
assert db.execute('SELECT COUNT(*) FROM fact_orders').fetchone()[0]==2
assert db.execute('SELECT SUM(attempt_amount) FROM fact_payment_attempts').fetchone()[0]==76
assert db.execute('SELECT SUM(recorded_succeeded_amount) FROM fact_payment_attempts').fetchone()[0]==38
assert db.execute('SELECT COUNT(*) FROM fact_support_tickets WHERE linked_order_id IS NULL').fetchone()[0]==1
res=db.execute('SELECT * FROM mart_finance_snapshot').fetchone()
assert abs(res['estimated_contribution_after_known_capacity_and_refunds']+9.2)<1e-6
assert res['unmatched_approved_refunds']==6
assert db.execute('SELECT mature_30_day_repeat_rate FROM mart_campaign_retention').fetchone()[0] is None
for name in (
    'assert_dimensional_grains.sql',
    'assert_dimensional_mart_reconciliation.sql',
    'assert_fact_amount_conservation.sql',
):
    path = TESTS / name
    rows=db.execute(sql(path)).fetchall()
    assert not rows,(path.name,[dict(x) for x in rows])
    print('PASS',path.name)
print('PASS: 22 dimension, fact and aggregate models; date spine, payment retry, orphan refund, grain, and financial/snapshot conservation.')
