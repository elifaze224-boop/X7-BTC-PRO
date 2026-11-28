"""V18: experimental settlement value research, no execution or order endpoints."""
import csv, io, json, math, sqlite3
from pathlib import Path
from contextlib import closing
from probability import num, fee

MIN_EDGE=.05
MAX_SPREAD=.04
SLIPPAGE=.01

def evaluate(p):
    out={'ready':False,'reason':p.get('reason','Waiting for model'),'ticker':p.get('ticker'),'at':p.get('at'),'sides':{},'min_edge':MIN_EDGE,'max_spread':MAX_SPREAD}
    if not p.get('ready'):return out
    vals=[num(p.get(k)) for k in ('yes','low','high','bid','ask')]
    if any(v is None for v in vals):return dict(out,reason='Waiting for fresh two-sided quote')
    fair,lo,hi,bid,ask=vals
    if not 0<=lo<=fair<=hi<=1 or not 0<bid<=ask<1:return dict(out,reason='Invalid model or quote')
    spread=ask-bid
    for side,prob,lower,upper,offer,exit_bid in [('yes',fair,lo,hi,ask,bid),('no',1-fair,1-hi,1-lo,1-bid,1-ask)]:
        entry=round(offer+SLIPPAGE,6)
        if entry>=1:continue
        cost=fee(entry); total=entry+cost
        edge=prob-total; stress=lower-total
        status='RESEARCH QUALIFIES' if spread<=MAX_SPREAD+1e-9 and stress>=MIN_EDGE-1e-9 else 'MODEL RICH' if edge<0 else 'INSUFFICIENT BUFFER'
        out['sides'][side]=dict(fair=prob,low=lower,high=upper,ask=offer,bid=exit_bid,entry=entry,fee=cost,total=total,edge=edge,stress=stress,breakeven=total,max_loss=total,max_gain=1-total,status=status,eligible=status=='RESEARCH QUALIFIES')
    return dict(out,ready=True,reason='Uncalibrated settlement model; not a scalp forecast',spread=spread,left=p.get('left'),mid=p.get('mid'))

class ValueResearch:
    def __init__(self):self.path=None;self.error='';self.retry={};self.cache={};self.cache_at=0
    def db(self):
        c=sqlite3.connect(self.path,timeout=2);c.row_factory=sqlite3.Row;return c
    def load(self,path):
        path=Path(path)
        if path==self.path:return
        path.parent.mkdir(parents=True,exist_ok=True);self.path=path
        try:
            with closing(self.db()) as c,c:
                c.execute('PRAGMA journal_mode=WAL')
                c.executescript('''CREATE TABLE IF NOT EXISTS samples(ticker TEXT, bucket TEXT, at REAL, close REAL, p REAL, mid REAL, outcome TEXT, PRIMARY KEY(ticker,bucket));
                CREATE TABLE IF NOT EXISTS decisions(id TEXT PRIMARY KEY,ticker TEXT,at REAL,close REAL,side TEXT,reason TEXT,accepted INTEGER,entry REAL,fee REAL,edge REAL,stress REAL,payload TEXT,outcome TEXT,pnl REAL);
                CREATE UNIQUE INDEX IF NOT EXISTS one_paper_per_market ON decisions(ticker) WHERE accepted=1;''')
        except Exception:self.path=None;raise
    def observe(self,path,p,v,sig,now):
        try:
            self.load(path);self._observe(p,v,sig,now);self.error=''
        except (sqlite3.Error,OSError,ValueError,KeyError,TypeError) as e:self.error=type(e).__name__+': pricing storage unavailable'
    def _observe(self,p,v,sig,now):
        model_ready=bool(p.get('ready') and v.get('ready'))
        ticker=p.get('ticker') if model_ready else sig.get('ticker'); left=num(p.get('left') if model_ready else sig.get('left'))
        if not ticker or left is None or not 0<left<=900:return
        end=now+left
        with closing(self.db()) as c,c:
            for name,target in [('10m',600),('5m',300),('2m',120)]:
                if model_ready and target-15<=left<=target:
                    c.execute('INSERT OR IGNORE INTO samples VALUES(?,?,?,?,?,?,NULL)',(ticker,name,now,end,p['yes'],p.get('mid')))
            side=sig.get('side');ident=sig.get('signal_id')
            if sig.get('direction') not in ('UP','DOWN') or side not in ('yes','no') or not ident or sig.get('ticker')!=ticker:return
            if c.execute('SELECT 1 FROM decisions WHERE id=?',(ident,)).fetchone():return
            q=v['sides'].get(side,{}) if model_ready else {}
            eligible=bool(q.get('eligible') and left>=90)
            if eligible and c.execute('SELECT 1 FROM decisions WHERE ticker=? AND accepted=1',(ticker,)).fetchone():eligible=False;reason='One paper position per contract'
            else:reason='Accepted settlement-value paper test' if eligible else ('Less than 90s left' if left<90 else q.get('status','Model or quote unavailable'))
            c.execute('INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL)',(ident,ticker,now,end,side,reason,int(eligible),q.get('entry'),q.get('fee'),q.get('edge'),q.get('stress'),json.dumps(v,allow_nan=False)))
    def pending(self,now):
        if self.path is None:return []
        try:
            with closing(self.db()) as c:
                rows=c.execute('SELECT ticker,MIN(close) close FROM (SELECT ticker,close FROM samples WHERE outcome IS NULL UNION ALL SELECT ticker,close FROM decisions WHERE outcome IS NULL) WHERE close<=? GROUP BY ticker ORDER BY close',(now-30,)).fetchall()
            pending=[r['ticker'] for r in rows if now>=self.retry.get(r['ticker'],0)][:8]
            for t in pending:self.retry[t]=now+120
            return pending
        except sqlite3.Error as e:self.error=type(e).__name__+': pending lookup failed';return []
    def grade(self,ticker,outcome):
        if outcome not in ('yes','no') or self.path is None:return
        try:
            with closing(self.db()) as c,c:
                c.execute('UPDATE samples SET outcome=? WHERE ticker=? AND outcome IS NULL',(outcome,ticker))
                c.execute('UPDATE decisions SET outcome=?,pnl=CASE WHEN accepted=1 THEN (CASE WHEN side=? THEN 1.0 ELSE 0.0 END)-entry-fee ELSE NULL END WHERE ticker=? AND outcome IS NULL',(outcome,outcome,ticker))
            self.retry.pop(ticker,None);self.cache_at=0
        except sqlite3.Error as e:self.error=type(e).__name__+': settlement write failed'
    def summary(self,now):
        if self.path is None:return {'error':self.error or 'Waiting for pricing collector'}
        if self.cache_at and now-self.cache_at<10:return dict(self.cache,error=self.error)
        try:
            with closing(self.db()) as c:
                buckets=[dict(r) for r in c.execute('''SELECT bucket,COUNT(*) n,SUM(outcome IS NOT NULL) graded,AVG(CASE WHEN outcome IS NOT NULL AND mid IS NOT NULL THEN (p-(outcome='yes'))*(p-(outcome='yes')) END) model_brier,AVG(CASE WHEN outcome IS NOT NULL AND mid IS NOT NULL THEN (mid-(outcome='yes'))*(mid-(outcome='yes')) END) market_brier,SUM(outcome IS NOT NULL AND mid IS NOT NULL) paired FROM samples GROUP BY bucket''')]
                stats=dict(c.execute('''SELECT COUNT(*) decisions,COALESCE(SUM(accepted),0) accepted,COALESCE(SUM(accepted=1 AND outcome IS NULL),0) pending,COALESCE(SUM(accepted=1 AND outcome IS NOT NULL),0) closed,COALESCE(SUM(pnl>0),0) wins,COALESCE(SUM(pnl),0) pnl FROM decisions''').fetchone())
                recent=[dict(r) for r in c.execute('SELECT ticker,side,reason,accepted,edge,stress,pnl FROM decisions ORDER BY at DESC LIMIT 5')]
            self.cache=dict(stats=stats,buckets=buckets,recent=recent);self.cache_at=now;return dict(self.cache,error=self.error)
        except sqlite3.Error as e:return {'error':type(e).__name__+': pricing summary failed'}
    def export(self):
        if self.path is None:return b'id,ticker,side,reason\n'
        with closing(self.db()) as c:
            cur=c.execute('SELECT * FROM decisions ORDER BY at');s=io.StringIO();w=csv.writer(s);w.writerow([x[0] for x in cur.description]);w.writerows(cur);return s.getvalue().encode()
