"""X7 V16 independent SQLite research collector. No order placement or credentials.
Signal observations are not fills. Fixed-horizon BTC direction is separate from paper P&L.
"""
import csv, io, json, math, sqlite3, time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from pathlib import Path
from contextlib import closing

HORIZONS=(15,30,60,120)
LATE=8

def number(v):
    try:
        v=float(v); return v if math.isfinite(v) else None
    except (TypeError,ValueError): return None

def fresh(now,at,maxage):
    at=number(at);return at is not None and 0<=now-at<=maxage

def safe_json(v):return json.dumps(v,allow_nan=False,separators=(',',':'))

class Research:
    def __init__(self):
        self.path=None;self.error='';self.cache={};self.cache_at=0;self.seen={};self.last_prune=0
    def connect(self):
        db=sqlite3.connect(self.path,timeout=2);db.row_factory=sqlite3.Row;return db
    def load(self,path):
        path=Path(path)
        if self.path==path:return
        path.parent.mkdir(parents=True,exist_ok=True);self.path=path
        try:
            with closing(self.connect()) as db, db:
                db.execute('PRAGMA journal_mode=WAL')
                db.executescript('''CREATE TABLE IF NOT EXISTS candidates(id TEXT PRIMARY KEY,ticker TEXT NOT NULL,bar INTEGER NOT NULL,side TEXT NOT NULL,observed REAL NOT NULL,price REAL NOT NULL,score INTEGER NOT NULL,details TEXT NOT NULL,last_state TEXT NOT NULL,last_reason TEXT,confirmed REAL,confirmed_details TEXT);
                CREATE TABLE IF NOT EXISTS horizons(id TEXT NOT NULL,seconds INTEGER NOT NULL,due REAL NOT NULL,status TEXT NOT NULL DEFAULT 'pending',observed REAL,price REAL,delta REAL,correct INTEGER,PRIMARY KEY(id,seconds));
                CREATE INDEX IF NOT EXISTS horizon_due ON horizons(status,due);
                CREATE TABLE IF NOT EXISTS trades(bot TEXT NOT NULL,id TEXT NOT NULL,entered REAL,exit_time REAL,status TEXT,pnl REAL,side TEXT,payload TEXT NOT NULL,PRIMARY KEY(bot,id));
                CREATE INDEX IF NOT EXISTS trades_exit ON trades(bot,status,exit_time);
                CREATE TABLE IF NOT EXISTS heartbeat(id INTEGER PRIMARY KEY CHECK(id=1),at REAL,feed TEXT,market TEXT,fresh INTEGER,loops INTEGER);
                CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,at REAL,ticker TEXT,state TEXT,reason TEXT);
                ''')
        except Exception:
            self.path=None;raise
    def collect(self, path, rows, state, sig, details, trials, now):
        try:
            self.load(path); self._collect(rows,state,sig,details,trials,now);self.error=''
        except (sqlite3.Error,OSError,ValueError,TypeError,KeyError) as e:self.error=type(e).__name__+': research storage unavailable'
    def _collect(self,rows,state,sig,details,trials,now):
        b=state.get('benchmark') or {};m=state.get('market') or {};ticker=m.get('ticker');last=rows[-1] if rows else {};price=number(b.get('price'));source=number(b.get('source_at'))
        live=state.get('feed')=='Streaming BRTI' and fresh(now,source,5) and price is not None
        active=bool(ticker and not state.get('market_error') and fresh(now,state.get('market_at'),15))
        updated={}
        with closing(self.connect()) as db, db:
            db.execute('INSERT INTO heartbeat VALUES(1,?,?,?,?,1) ON CONFLICT(id) DO UPDATE SET at=excluded.at,feed=excluded.feed,market=excluded.market,fresh=excluded.fresh,loops=heartbeat.loops+1',(now,state.get('feed',''),ticker,int(live and active)))
            marker=last.get('ema_signal');bar=last.get('t');direction=sig.get('direction','WAIT');reason=str(sig.get('reason',''))[:220]
            if live and active and marker in ('up','down') and bar==int(now//30)*30-30:
                side='yes' if marker=='up' else 'no';ident=f'{ticker}:{bar}:{side}'
                q=state.get('quote') or {};quote_ok=q.get('ticker')==ticker and fresh(now,q.get('at'),5)
                info={k:details.get(k) for k in ('checks','rsi','coinbase','kalshi','pivot_target','pivot_side','pivot_overdue','score')}
                info.update(btc_price=price,yes_bid=number(q.get('yes_bid_dollars')) if quote_ok else None,yes_ask=number(q.get('yes_ask_dollars')) if quote_ok else None,seconds_left=number(sig.get('left')),reason=reason)
                payload=safe_json(info);score=int(details.get('score') or 0)
                old=db.execute('SELECT last_state,last_reason,confirmed FROM candidates WHERE id=?',(ident,)).fetchone()
                if old is None:
                    db.execute('INSERT INTO candidates VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL)',(ident,ticker,bar,side,now,price,score,payload,direction,reason))
                    db.executemany('INSERT INTO horizons(id,seconds,due) VALUES(?,?,?)',[(ident,h,now+h) for h in HORIZONS])
                else:db.execute('UPDATE candidates SET last_state=?,last_reason=? WHERE id=?',(direction,reason,ident))
                if direction in ('UP','DOWN') and sig.get('side')==side and (old is None or old['confirmed'] is None):
                    db.execute('UPDATE candidates SET confirmed=?,confirmed_details=? WHERE id=?',(now,payload,ident))
                if old is None or old['last_state']!=direction:
                    db.execute('INSERT INTO events(at,ticker,state,reason) VALUES(?,?,?,?)',(now,ticker,direction,reason))
            # Only grade using the first observed fresh benchmark at/after due; never backfill across outages.
            db.execute("UPDATE horizons SET status='missing' WHERE status='pending' AND due<?",(now-LATE,))
            if live:
                due=db.execute("SELECT h.id,h.seconds,c.price,c.side FROM horizons h JOIN candidates c ON c.id=h.id WHERE h.status='pending' AND h.due<=? AND h.due>=?",(source,now-LATE)).fetchall()
                for r in due:
                    delta=price-r['price'];correct=int(delta>0 if r['side']=='yes' else delta<0)
                    db.execute("UPDATE horizons SET status='graded',observed=?,price=?,delta=?,correct=? WHERE id=? AND seconds=?",(source,price,delta,correct,r['id'],r['seconds']))
            # Mirror the existing paper journals without changing their strategy or P&L rules.
            for bot,trial in trials.items():
                for ident,r in trial.rows.items():
                    key=(bot,ident);payload=safe_json(r)
                    if self.seen.get(key)==payload:continue
                    db.execute('INSERT INTO trades VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(bot,id) DO UPDATE SET entered=excluded.entered,exit_time=excluded.exit_time,status=excluded.status,pnl=excluded.pnl,side=excluded.side,payload=excluded.payload',(bot,ident,r.get('entered'),r.get('exit_time'),r.get('status'),number(r.get('pnl')),r.get('side'),payload));updated[key]=payload
            if now-self.last_prune>3600:
                db.execute('DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT 1000)')
        self.seen.update(updated)
        if now-self.last_prune>3600:self.last_prune=now
    def summary(self,now):
        if self.path is None:return {'error':self.error or 'Waiting for background collector'}
        if now-self.cache_at<10:return dict(self.cache,error=self.error)
        try:
            with closing(self.connect()) as db:
                hb=db.execute('SELECT * FROM heartbeat').fetchone();counts=db.execute('SELECT COUNT(*) n,COUNT(confirmed) confirmed FROM candidates').fetchone()
                horizon=[dict(r) for r in db.execute("SELECT seconds,COUNT(*) n,SUM(status='graded') graded,SUM(status='missing') missing,SUM(CASE WHEN status='graded' THEN correct ELSE 0 END) correct FROM horizons GROUP BY seconds ORDER BY seconds")]
                trades=[dict(r) for r in db.execute("SELECT bot,COUNT(*) n,SUM(status='closed') closed,SUM(status='unpriced') unpriced,SUM(CASE WHEN status='closed' AND pnl>0 THEN 1 ELSE 0 END) wins,COALESCE(SUM(CASE WHEN status='closed' THEN pnl END),0) pnl FROM trades GROUP BY bot ORDER BY bot")]
                # Eastern entry hours. Closed V15 trades only; no implication of future performance.
                hours=[dict(hour=i,closed=0,wins=0,pnl=0) for i in range(24)];equity=[];total=0;peak=0;dd=0
                closed=db.execute("SELECT entered,exit_time,pnl FROM trades WHERE bot='prepare30' AND status='closed' AND pnl IS NOT NULL ORDER BY exit_time,id").fetchall()
                for r in closed:
                    if r['entered'] is not None:
                        hour=datetime.fromtimestamp(r['entered'],timezone.utc).astimezone(ZoneInfo('America/New_York')).hour;h=hours[hour];h['closed']+=1;h['wins']+=int(r['pnl']>0);h['pnl']+=r['pnl']
                    total+=r['pnl'];peak=max(peak,total);dd=max(dd,peak-total);equity.append(round(total,4))
                # Downsample long histories while retaining first and last.
                if len(equity)>120:equity=[equity[round(i*(len(equity)-1)/119)] for i in range(120)]
                self.cache=dict(heartbeat=dict(hb) if hb else None,candidates=counts['n'],confirmed=counts['confirmed'],horizons=horizon,trades=trades,hours=hours,equity=equity,drawdown=round(dd,4),events=[dict(r) for r in db.execute('SELECT at,state,reason FROM events ORDER BY id DESC LIMIT 8')]);self.cache_at=now
            return dict(self.cache,error=self.error)
        except (sqlite3.Error,OSError,ValueError) as e:return {'error':type(e).__name__+': research summary unavailable'}
    def export(self):
        if self.path is None:return b'id,seconds,status\n'
        with closing(self.connect()) as db:
            cur=db.execute('SELECT c.*,h.seconds,h.due,h.status,h.observed horizon_at,h.price horizon_price,h.delta,h.correct FROM candidates c JOIN horizons h ON c.id=h.id ORDER BY c.observed,h.seconds');out=io.StringIO();w=csv.writer(out);w.writerow([x[0] for x in cur.description]);w.writerows(cur);return out.getvalue().encode()
