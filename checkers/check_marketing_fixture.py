"""Synthetic local contract tests (SQLite, not Redshift integration).
Fixtures cover attribution, uncertainty, retention censorship, repeated customers,
same session ID for different users, sequence gaps and tied event timestamps.
"""
from datetime import datetime,timedelta
from pathlib import Path
import re
import sqlite3

ROOT=Path(__file__).resolve().parents[1]
MODELS=ROOT/'dbt/models/intermediate/marketing'
TESTS=ROOT/'dbt/tests'
db=sqlite3.connect(':memory:')
db.row_factory=sqlite3.Row


def datediff(unit,start,end):
    if start is None or end is None:
        return None
    return int((datetime.fromisoformat(end)-datetime.fromisoformat(start)).total_seconds())


def dateadd(unit,amount,raw):
    if raw is None:
        return None
    assert unit=='day'
    return (datetime.fromisoformat(raw)+timedelta(days=amount)).isoformat(sep=' ')


db.create_function('DATEDIFF',3,datediff)
db.create_function('DATEADD',3,dateadd)


def sql(path):
    s=path.read_text()
    s=re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}",r"\1",s)
    s=re.sub(r'(DATEADD|DATEDIFF)\((day|second),',r"\1('\2',",s,flags=re.I)
    # SQLite CAST(text AS DATE) returns numeric year, not a date; use date().
    s=re.sub(r'CAST\(([^()]+) AS DATE\)',r'date(\1)',s,flags=re.I)
    assert '{{' not in s
    return s


def fixture(name,cols,rows):
    db.execute(f'CREATE TABLE {name} ({cols})')
    db.executemany(f'INSERT INTO {name} VALUES ({",".join("?" for _ in rows[0])})',rows)


fixture('stg_restaurants','restaurant_id TEXT,city TEXT',[('R','City')])
fixture('stg_users','user_id TEXT,signup_at TEXT',[(f'U{i}','2026-09-01 00:00:00') for i in range(1,8)])
fixture('stg_marketing_campaigns_promos','campaign_promo_id TEXT,promo_code TEXT,target_city TEXT,discount_type TEXT,discount_value REAL,min_order_subtotal REAL,start_date TEXT,end_date TEXT',
        [('P1','SAVE5','City','fixed_amount',5,10,'2026-09-01','2026-11-30'),
         ('P2','SAVE20','City','percentage',20,10,'2026-09-01','2026-11-30')])
rows=[]
def order(order_id,user,day,promo,discount,status='delivered',subtotal=20):
    placed=day+' 10:00:00'
    delivered=day+' 10:30:00' if status=='delivered' else None
    rows.append((order_id,user,'R',placed,delivered,status,promo,subtotal,discount,subtotal-discount+3))
order('A','U1','2026-10-01','SAVE5',5)
order('B','U1','2026-10-05','SAVE5',5)
order('C','U1','2026-10-06',None,0)
order('D','U2','2026-10-29','SAVE20',4)
order('E','U2','2026-10-30',None,0)
order('F','U3','2026-10-10',None,5)            # one possible inferred code: exclude
order('G','U4','2026-10-10',None,5,subtotal=25) # both campaigns amount-match
order('H','U5','2026-10-10',None,5)           # linked event code only
order('I','U6','2026-10-10','SAVE5',5)        # conflicting event code
order('J','U7','2026-11-05','SAVE5',5,'cancelled')
fixture('stg_orders','order_id TEXT,user_id TEXT,restaurant_id TEXT,placed_at TEXT,delivered_at TEXT,order_status TEXT,promo_code TEXT,subtotal_amount REAL,discount_amount REAL,total_amount REAL',rows)
db.execute("""CREATE TABLE int_order_reconciliation AS SELECT *,
    CASE WHEN order_status='delivered' THEN 'match_within_cent' ELSE 'no_success' END AS payment_reconciliation_status,
    CASE WHEN order_status='delivered' THEN 1 ELSE 0 END AS succeeded_payment_count FROM stg_orders""")

events=[]
def event(user,session,event_name,ts,order_id=None,code=None):
    events.append((f'E{len(events):03}',user,session,event_name,'2026-10-01 '+ts,order_id,code,'android','City'))
for name,t in [('app_opened','09:00:00'),('restaurant_viewed','09:01:00'),('item_added','09:02:00'),('checkout_started','09:03:00'),('order_placed','09:04:00')]:
    event('U1','SAME',name,t,'A' if name=='order_placed' else None,'SAVE5' if name=='order_placed' else None)
event('U2','SAME','app_opened','09:00:00')
event('U2','SAME','restaurant_viewed','09:01:00')
event('U2','SAME','order_placed','09:04:00','D') # no complete checkout sequence
event('U3','TIE','app_opened','09:00:00')
event('U3','TIE','restaurant_viewed','09:00:00') # timestamp tie not a proven view sequence
event('U5','EVENT','order_placed','09:04:00','H','SAVE5')
event('U6','CONFLICT','order_placed','09:04:00','I','SAVE20')
event('U1','DROPOFF','app_opened','09:10:00')
event('U1',None,'app_opened','09:10:00') # invalid identity retained upstream, excluded explicitly
fixture('stg_app_events','event_id TEXT,user_id TEXT,session_id TEXT,event_name TEXT,event_timestamp TEXT,order_id TEXT,promo_code TEXT,device_platform TEXT,city TEXT',events)

names=['int_order_promotion_attribution','int_customer_order_history','int_customer_campaign_participation',
       'int_campaign_retention','int_customer_sessions','int_session_funnel','int_session_funnel_summary']
for name in names:
    db.execute(f'CREATE TABLE {name} AS '+sql(MODELS/(name+'.sql')))

promo={r['order_id']:r for r in db.execute('SELECT * FROM int_order_promotion_attribution')}
assert len(promo)==10
assert promo['A']['attributed_campaign_promo_id']=='P1'
assert promo['C']['attribution_status']=='no_code_no_discount'
assert promo['F']['attribution_status']=='missing_code_unique_candidate' and promo['F']['attributed_campaign_promo_id'] is None
assert promo['G']['attribution_status']=='missing_code_ambiguous_candidates'
assert promo['H']['attribution_status']=='event_code_context_amount_match' and promo['H']['attributed_campaign_promo_id'] is None
assert promo['I']['attribution_status']=='conflicting_recorded_codes'
participants={(r['user_id'],r['campaign_promo_id']):r for r in db.execute('SELECT * FROM int_customer_campaign_participation')}
assert len(participants)==2
assert participants['U1','P1']['observed_campaign_purchase_count']==2
assert participants['U1','P1']['observed_repeat_order_count']==2
assert participants['U1','P1']['non_discounted_repeat_order_count']==1
assert participants['U1','P1']['has_full_30_day_window']==1
assert participants['U2','P2']['has_full_30_day_window']==0
retention={r['campaign_promo_id']:r for r in db.execute('SELECT * FROM int_campaign_retention')}
assert retention['P1']['mature_30_day_repeat_rate']==1
assert retention['P2']['mature_30_day_repeat_rate'] is None
funnel={(r['user_id'],r['session_id']):r for r in db.execute('SELECT * FROM int_session_funnel')}
assert len(funnel)==6
assert funnel['U1','SAME']['funnel_status']=='ordered_with_transaction_link'
assert funnel['U2','SAME']['funnel_status']=='order_event_without_complete_sequence'
assert funnel['U3','TIE']['funnel_status']=='view_sequence_gap'
assert funnel['U1','DROPOFF']['funnel_status']=='observed_stop_after_open'
summary=db.execute("SELECT * FROM int_session_funnel_summary WHERE report_scope='all_snapshot'").fetchone()
assert summary['distinct_customer_sessions']==6 and summary['distinct_customers']==5
assert summary['opened_sessions']==4 and summary['verified_order_sessions']==1
for path in sorted(TESTS.glob('assert_marketing_*.sql')):
    failures=db.execute(sql(path)).fetchall()
    assert not failures,(path.name,[dict(f) for f in failures])
    print('PASS',path.name)
print('PASS: 7 marketing models; verified/missing/ambiguous promo evidence, mature/incomplete follow-up, distinct customer-sessions, sequence gaps and ties.')
