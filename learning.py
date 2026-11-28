"""V21 read-only BTC research analysis. No trading or rule mutation.
A fixed weekly forward test selects one rule on previous data only.
First observation per contract; 60s direction labels, NOT contract returns.
"""
import json, math, sqlite3, time, threading
from contextlib import closing
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pathlib import Path

ET=ZoneInfo('America/New_York')
MIN_TRAIN=50
MIN_TEST=30
MIN_COVERAGE=.8
MIN_LIFT=.05
HORIZON=60
# Fixed prior rules; no grid search on the holdout.
RULES=(('rsi','RSI >50 / <50'),('coinbase','Coinbase aligned'),('kalshi','Kalshi aligned'),('pivot','Pivot aligned'),('flows','Both flows aligned'),('rsi_flows','RSI + both flows'),('all','All five at first observation'),('strong','RSI + both flows ≥60%'))
BOT_NAMES={'ema30':'A · Raw 30s','flow30':'B · Both flows','confluence30':'C · Five conditions','prepare30':'D · Prepare','exit30':'E · Momentum exit','ema10':'10s shadow','ema60':'1m shadow'}

def finite(v):
    return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v)

def limits(now):
    d=datetime.fromtimestamp(now,ET).date();monday=d-timedelta(days=d.weekday())
    midnight=lambda day:datetime(day.year,day.month,day.day,tzinfo=ET).timestamp()
    return midnight(monday-timedelta(days=21)),midnight(monday),midnight(d)

def aligned(value,side,threshold=50):
    if not finite(value) or not 0<=value<=100:return False
    return value>50 if threshold==50 and side=='yes' else value<50 if threshold==50 else value>=threshold if side=='yes' else value<=100-threshold

def features(row):
    try:d=json.loads(row['details'])
    except (ValueError,TypeError):return {}
    if not isinstance(d,dict):return {}
    side=row['side'];c=d.get('checks') or {}
    if not isinstance(c,dict):c={}
    r=aligned(d.get('rsi'),side); cb=aligned(d.get('coinbase'),side);k=aligned(d.get('kalshi'),side);p=d.get('pivot_side')==side
    return dict(rsi=r,coinbase=cb,kalshi=k,pivot=p,flows=cb and k,rsi_flows=r and cb and k,all=c.get('signal') is True and r and cb and k and p,strong=r and aligned(d.get('coinbase'),side,60) and aligned(d.get('kalshi'),side,60))

def metrics(rows):
    n=len(rows);g=[r for r in rows if r['correct'] in (0,1)];count=len(g);wins=sum(r['correct'] for r in g);rate=wins/count if count else None
    # Descriptive Wilson interval, not a guarantee (market observations may be dependent).
    ci=None
    if count:
        z=1.96;den=1+z*z/count;center=(rate+z*z/(2*count))/den;rad=z*math.sqrt(rate*(1-rate)/count+z*z/(4*count*count))/den;ci=[max(0,center-rad),min(1,center+rad)]
    return dict(n=n,graded=count,missing=n-count,wins=wins,rate=rate,coverage=count/n if n else 0,interval=ci)

def enough(m,n):return m['graded']>=n and m['coverage']>=MIN_COVERAGE

def analyze(db,now):
    start,cut,day=limits(now)
    # Include the first marker per contract even if its outcome is missing; never pick a later winner.
    # Read only completed windows, preserving the original first snapshot. The 8s grading tolerance
    # comes from V16. Exclude any training outcome observed at/after the weekly cutoff.
    raw=db.execute('''SELECT c.id,c.ticker,c.side,c.observed,c.details,h.correct,h.status,h.observed AS graded_at,h.due
      FROM candidates c JOIN horizons h ON c.id=h.id AND h.seconds=60
      WHERE c.observed>=? AND c.observed<=? ORDER BY c.observed,c.id''',(start,now-HORIZON-8)).fetchall()
    unique={}
    for r in raw:
        if r['side'] not in ('yes','no'):continue
        if r['ticker'] not in unique:unique[r['ticker']]=dict(r)
    train=[];test=[];train_tickers=set()
    for r in unique.values():
        t=r['observed'];before=t<cut
        if before:train_tickers.add(r['ticker'])
        if before and t+HORIZON+8>=cut:continue
        if not before and r['ticker'] in train_tickers:continue
        asof=cut if before else now
        valid=(r['status']=='graded' and r['correct'] in (0,1) and finite(r['graded_at']) and finite(r['due']) and r['due']<=r['graded_at']<=r['due']+8 and r['graded_at']<asof)
        r['correct']=r['correct'] if valid else None
        r['features']=features(r)
        (train if before else test).append(r)
    base=metrics(train);test_base=metrics(test);comparisons=[];eligible=[]
    for key,label in RULES:
        m=metrics([r for r in train if r['features'].get(key)])
        lift=m['rate']-base['rate'] if m['rate'] is not None and base['rate'] is not None else None
        row=dict(key=key,label=label,**m,lift=lift);comparisons.append(row)
        if enough(base,MIN_TRAIN) and enough(m,MIN_TRAIN) and lift is not None and lift>=MIN_LIFT:eligible.append(row)
    # Selection uses only the training set; no holdout leaderboard to cherry-pick.
    selected=max(eligible,key=lambda r:(r['interval'][0],r['graded'],r['key'])) if eligible else None
    hold=None;state='COLLECTING TRAINING DATA' if not enough(base,MIN_TRAIN) else 'NO TRAINING RULE QUALIFIES'
    if selected:
        hold=metrics([r for r in test if r['features'].get(selected['key'])]);lift=hold['rate']-test_base['rate'] if hold['rate'] is not None and test_base['rate'] is not None else None
        hold=dict(hold,lift=lift)
        state='COLLECTING HOLDOUT DATA'
        if enough(hold,MIN_TEST) and enough(test_base,MIN_TEST):
            state='DIRECTIONAL LIFT OBSERVED · RESEARCH ONLY' if lift is not None and lift>=MIN_LIFT else 'NO REQUIRED HOLDOUT LIFT'
    # Directional results by Eastern entry hour, training only; no automatic time filter.
    hours=[]
    for hour in range(24):
        m=metrics([r for r in train if datetime.fromtimestamp(r['observed'],ET).hour==hour]);hours.append(dict(hour=hour,**m,eligible=enough(m,20)))
    reports={}
    for name,begin in [('today',day),('week',cut)]:
        entries={}
        for r in db.execute("SELECT bot,COUNT(*) closed,COALESCE(SUM(pnl>0),0) wins,COALESCE(SUM(pnl),0) pnl FROM trades WHERE status='closed' AND pnl IS NOT NULL AND exit_time>=? AND exit_time<=? GROUP BY bot",(begin,now)):
            entries[r['bot']]=dict(r)
        reports[name]=[dict(bot=key,label=label,closed=0,wins=0,pnl=0)|entries.get(key,{}) for key,label in BOT_NAMES.items()]
    return dict(at=now,status=state,train_start=start,cutoff=cut,horizon=HORIZON,train=base,test=test_base,selected=selected,holdout=hold,filters=comparisons,hours=hours,reports=reports,minimum_train=MIN_TRAIN,minimum_test=MIN_TEST,minimum_coverage=MIN_COVERAGE,minimum_lift=MIN_LIFT)

class Learning:
    def __init__(self):self.cache={'status':'Waiting for research database'};self.lock=threading.Lock()
    def refresh(self,path,now):
        try:
            with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
                db.row_factory=sqlite3.Row;db.execute('PRAGMA query_only=ON');db.execute('BEGIN');result=analyze(db,now)
        except (sqlite3.Error,OSError,ValueError,TypeError,OverflowError):result={'at':now,'status':'Research database not ready or unavailable'}
        with self.lock:self.cache=result
    def snapshot(self):
        with self.lock:return dict(self.cache)
    def run(self,path):
        while True:
            self.refresh(path,time.time());time.sleep(60)
