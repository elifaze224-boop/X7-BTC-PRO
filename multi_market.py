"""V20 independent ETH/SOL spot-momentum baseline, public GET only, simulated settlement.
Coinbase spot is a proxy, not the official CF settlement benchmark. No probability estimate.
"""
import csv, io, json, math, sqlite3, threading, time
from pathlib import Path
from urllib.parse import quote
from contextlib import closing
import requests
from weather_research import num, timestamp, fee
ASSETS={'ETH':'KXETH15M','SOL':'KXSOL15M'}
INTERVAL=20

def candles(asset):
    r=requests.get(f'https://api.exchange.coinbase.com/products/{asset}-USD/candles',params={'granularity':60},timeout=8,headers={'User-Agent':'X7-research/20'},allow_redirects=False)
    if r.status_code!=200:raise RuntimeError('Spot HTTP '+str(r.status_code))
    return r.json()

def momentum(raw,now):
    end=int(now//60)*60
    bars={}
    for x in raw:
        if not isinstance(x,(list,tuple)) or len(x)!=6:continue
        t=num(x[0]); c=num(x[4]);v=num(x[5])
        if t is None or c is None or v is None or c<=0 or v<=0 or t%60 or not end-240<=t<end:continue
        if t in bars: return None
        bars[int(t)]=c
    keys=list(range(end-240,end,60))
    if not all(k in bars for k in keys):return None
    a=[bars[k] for k in keys]; changes=[y/x-1 for x,y in zip(a,a[1:])]
    side='yes' if all(x>0 for x in changes) else 'no' if all(x<0 for x in changes) else None
    return dict(side=side,spot=a[-1],return3=a[-1]/a[0]-1,bar_end=end,source='Coinbase completed 1m candles (proxy)')

def evaluate(asset,markets,raw,now):
    series=ASSETS[asset]; matches=[]
    for m in markets:
        t=m.get('ticker',''); start=timestamp(m.get('open_time')); close=timestamp(m.get('close_time'))
        if t.startswith(series+'-') and m.get('status') in ('active','open') and m.get('market_type','binary')=='binary' and start is not None and close is not None and start<=now<close and 899<=close-start<=901:matches.append((m,close,start))
    if len(matches)!=1:return {'status':'Waiting for unique active 15m contract'}
    m,close,start=matches[0]; rules=str(m.get('rules_primary',''))+' '+str(m.get('rules_secondary',''))
    if 'cf benchmark' not in rules.lower():return {'status':'Unsupported settlement rules'}
    mom=momentum(raw,now)
    out=dict(status='Waiting for completed spot candles',ticker=m['ticker'],close=close,at=now,sides={},momentum=mom)
    for side in ('yes','no'):
        bid=num(m.get(side+'_bid_dollars'));ask=num(m.get(side+'_ask_dollars'));size=num(m.get(side+'_ask_size_fp'))
        if bid is not None and ask is not None and 0<=bid<=ask<1 and ask>0:out['sides'][side]=dict(bid=bid,ask=ask,size=size)
    if not mom:return out
    side=mom['side']; q=out['sides'].get(side) or {}; left=close-now
    # Fixed observation window; never backfill missed observations. No inferred fair value.
    out.update(status='Watching spot momentum',candidate=side)
    if not 240<left<=300:return dict(out,status='Watching · research window 4–5m to close')
    if mom['bar_end']-240<start:return dict(out,status='Waiting for within-contract spot candles')
    if not side:return dict(out,status='Mixed spot momentum · no setup')
    if not q or q['size'] is None or q['size']<1 or q['ask']-q['bid']>.05+1e-9:return dict(out,status='Quote unavailable / spread too wide')
    entry=round(q['ask']+.01,4)
    if entry>=1:return dict(out,status='No room after slippage')
    cost=entry+fee(entry)
    if cost>=1:return dict(out,status='Entry cost at least payout')
    return dict(out,status='Paper baseline qualifies',paper=dict(asset=asset,ticker=m['ticker'],side=side,at=now,closes=close,cost=cost,detail=json.dumps(out,allow_nan=False)))

class MultiMarket:
    def __init__(self):self.path=None;self.lock=threading.Lock();self.data={}
    def connect(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        db=sqlite3.connect(self.path,timeout=5);db.row_factory=sqlite3.Row
        db.execute('PRAGMA journal_mode=WAL');db.execute('CREATE TABLE IF NOT EXISTS paper(asset TEXT,ticker TEXT PRIMARY KEY,side TEXT,at REAL,closes REAL,cost REAL,detail TEXT,result TEXT,pnl REAL)');db.commit();return db
    def record(self,db,p):
        if not p:return
        with db:db.execute('INSERT OR IGNORE INTO paper VALUES(?,?,?,?,?,?,?,NULL,NULL)',tuple(p[k] for k in ('asset','ticker','side','at','closes','cost','detail')))
    def grade(self,db,ticker,result):
        if result not in ('yes','no'):return
        with db:db.execute('UPDATE paper SET result=?,pnl=ROUND(CASE WHEN side=? THEN 1-cost ELSE -cost END,4) WHERE ticker=? AND result IS NULL',(result,result,ticker))
    def stats(self,db,asset):return dict(db.execute('SELECT COUNT(*) total,COUNT(result) settled,COALESCE(SUM(pnl>0),0) wins,COALESCE(SUM(pnl),0) pnl FROM paper WHERE asset=?',(asset,)).fetchone())
    def snapshot(self,now):
        with self.lock:out={k:dict(v) for k,v in self.data.items()}
        for k,v in out.items():
            if not 0<=now-v.get('at',0)<=90 or (v.get('close') is not None and now>=v['close']):out[k]=dict(status='Scan stale / waiting',stats=v.get('stats',{}),at=v.get('at',0))
        return out
    def export(self):
        if self.path is None or not self.path.exists():raise RuntimeError('Database not initialized')
        with closing(sqlite3.connect(self.path,timeout=5)) as db:
            cur=db.execute('SELECT * FROM paper ORDER BY at');buf=io.StringIO();w=csv.writer(buf);w.writerow([x[0] for x in cur.description]);w.writerows(cur);return buf.getvalue().encode()
    def run(self,get,path):
        db=None;next_grade=0
        while True:
            try:
                if db is None:db=self.connect(path)
                now=time.time()
                if now>=next_grade:
                    next_grade=now+90
                    for r in db.execute('SELECT ticker FROM paper WHERE result IS NULL AND closes<=? ORDER BY closes LIMIT 8',(now,)).fetchall():
                        try:
                            m=get('/markets/'+quote(r['ticker'],safe=''))['market']
                            if m.get('ticker')==r['ticker'] and m.get('status') in ('finalized','settled'):self.grade(db,r['ticker'],m.get('result'))
                        except Exception:continue
                for asset,series in ASSETS.items():
                    try:
                        raw=candles(asset);r=get('/markets',{'series_ticker':series,'status':'open','limit':100})
                        if r.get('cursor'):raise ValueError('Incomplete market list')
                        now=time.time();out=evaluate(asset,r.get('markets',[]),raw,now);self.record(db,out.pop('paper',None))
                    except Exception as exc:out={'status':'Feed unavailable: '+type(exc).__name__}
                    out.update(at=time.time(),stats=self.stats(db,asset))
                    with self.lock:self.data[asset]=out
            except Exception as exc:
                with self.lock:
                    self.data={a:dict(status='Collector unavailable: '+type(exc).__name__,at=time.time()) for a in ASSETS}
            time.sleep(INTERVAL)
