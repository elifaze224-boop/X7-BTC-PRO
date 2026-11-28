"""X7 V24: separate simulated BTC 15-minute bankrolls. No execution endpoints."""
import csv, io, math, sqlite3
from contextlib import closing
from datetime import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from ema_strategy import signal, num
from confluence import evaluate, prepared
from momentum import ExitMonitor, fresh

BOTS={'raw':'A · Raw 30s','flow':'B · Both flows','precision':'C · Five confirmations'}
START=10000; STAKE=1000; TARGET=1000; LOCK_GAIN=500

def cents(x,up):
    return int((Decimal(str(x))*100).to_integral_value(rounding=ROUND_CEILING if up else ROUND_FLOOR))
def fee(p): return (7*p*(100-p)+9999)//10000

def quote_prices(state,now):
    m=state.get('market') or {}; q=state.get('quote') or {}; b=state.get('benchmark') or {}; ticker=m.get('ticker')
    if not ticker or not ticker.startswith('KXBTC15M-') or state.get('market_error') or not fresh(now,state.get('market_at'),15) or q.get('ticker')!=ticker or not fresh(now,q.get('at'),5):return None
    bid=num(q.get('yes_bid_dollars')); ask=num(q.get('yes_ask_dollars'))
    if bid is None or ask is None or not 0<bid<=ask<1:return None
    # Complement in decimal arithmetic, not binary floats.
    return {'yes':(cents(ask,True)+1,max(0,cents(bid,False)-1)), 'no':(cents(Decimal(1)-Decimal(str(bid)),True)+1,max(0,cents(Decimal(1)-Decimal(str(ask)),False)-1)), 'spread':ask-bid,'live':state.get('feed')=='Streaming BRTI' and fresh(now,b.get('source_at'),5)}

def heavy_push(flows,side):
    if not flows.get('fresh'):return False
    for venue in ('coinbase','kalshi'):
        windows=(flows.get(venue) or {}).get('windows') or {}
        values=[num((windows.get(str(n)) or {}).get('pct')) for n in (10,30,60)]
        if any(x is None for x in values):return False
        a,b,c=values if side=='yes' else [100-x for x in values]
        if not (a>=65 and b>=55 and c>50 and a>=c):return False
    return True

class Challenge:
    def __init__(self):
        self.path=None;self.prep={};self.monitor=ExitMonitor();self.cache={'status':'Waiting for collector','bots':[]};self.last_refresh=0;self.last_checks={};self.error='';self.last_settle={}
    def connect(self):
        db=sqlite3.connect(self.path,timeout=3);db.row_factory=sqlite3.Row;return db
    def init(self,path):
        if self.path==path:return
        with closing(sqlite3.connect(path,timeout=3)) as db,db:
            db.executescript('''PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS markets(ticker TEXT PRIMARY KEY, opened REAL, closes REAL, first_seen REAL);
            CREATE TABLE IF NOT EXISTS trades(bot TEXT,ticker TEXT,side TEXT,entered REAL,closes REAL,qty INTEGER,entry INTEGER,cost INTEGER,entry_fee INTEGER,closed REAL,exit INTEGER,exit_fee INTEGER,proceeds INTEGER,pnl INTEGER,reason TEXT,peak INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(bot,ticker));
            CREATE INDEX IF NOT EXISTS challenge_pending ON trades(closed,closes);
            ''')
        self.path=path
    def scan(self,path,rows,state,pivot,flows,now):
        try:
            self.init(path);self._scan(rows,state,pivot,flows,now);self.error=''
        except (sqlite3.Error,OSError,ValueError,TypeError,KeyError,OverflowError) as exc:
            self.error='Challenge unavailable: '+type(exc).__name__;self.cache=dict(self.cache,status=self.error,at=None)
    def _scan(self,rows,state,pivot,flows,now):
        m=state.get('market') or {};ticker=m.get('ticker');close=opened=None
        if ticker and ticker.startswith('KXBTC15M-'):
            try:close=datetime.fromisoformat(m['close_time'].replace('Z','+00:00')).timestamp();opened=datetime.fromisoformat(m['open_time'].replace('Z','+00:00')).timestamp()
            except (KeyError,ValueError,TypeError,AttributeError):pass
        active=bool(close and opened and max(opened,close-900)<=now<close and not state.get('market_error') and fresh(now,state.get('market_at'),15))
        prices=quote_prices(state,now) if active else None
        base=signal(rows,state,now,30)
        flow,_,_=evaluate(base,rows,state,pivot,now)
        full,_=prepared(rows,state,pivot,now,self.prep)
        signals={'raw':base,'flow':flow,'precision':full}
        rsi=rows[-1].get('rsi') if rows and rows[-1].get('t')==int(now//30)*30-30 else None
        checks={};marks={}
        with closing(self.connect()) as db,db:
            if active:db.execute('INSERT OR IGNORE INTO markets VALUES(?,?,?,?)',(ticker,opened,close,now))
            existing=list(db.execute('SELECT * FROM trades WHERE closed IS NULL'))
            self.monitor.prune({r['bot']+':'+r['ticker'] for r in existing})
            for r in existing:
                bot=r['bot']; ident=bot+':'+r['ticker']
                if r['ticker']!=ticker or not prices or not prices['live'] or now>=r['closes']:
                    self.monitor.memory.pop(ident,None)
                    checks[bot]='Awaiting settlement' if now>=r['closes'] else 'Open · waiting for fresh quote';continue
                px=prices[r['side']][1]; exit_fee=fee(px)*r['qty']; pnl=px*r['qty']-exit_fee-r['cost']
                peak=max(r['peak'],pnl);marks[bot]={'pnl':pnl/100,'exit':px,'peak':peak/100,'at':now}
                if peak>r['peak']:db.execute('UPDATE trades SET peak=? WHERE bot=? AND ticker=?',(peak,bot,ticker))
                warning=self.monitor.evaluate({'signal_id':ident,'side':r['side'],'ticker':ticker},flows,rsi,state,now)
                reason='Net $10 target' if pnl>=TARGET else 'Net $5+ · confirmed reversal' if pnl>=LOCK_GAIN and warning['exit'] else None
                # If even settlement cannot reach $10, accept $5 rather than wait for an impossible target.
                if not reason and pnl>=LOCK_GAIN and r['qty']*100-r['cost']<TARGET:reason='Net $5+ · $10 target infeasible'
                if reason:
                    self.close(db,r,now,px,exit_fee,reason);checks[bot]=reason;marks.pop(bot,None)
                else:checks[bot]='Open · '+('reversal watch' if warning['status'] in ('WEAKENING','EXIT_WARNING') else 'strong aligned push · holding for $10' if heavy_push(flows,r['side']) else 'holding for target')
            if active:
                for bot,sig in signals.items():
                    if db.execute('SELECT 1 FROM trades WHERE bot=? AND ticker=?',(bot,ticker)).fetchone():
                        checks.setdefault(bot,'Already traded this contract');continue
                    # Do not spend on a new contract while older exposure is still unresolved.
                    if db.execute('SELECT 1 FROM trades WHERE bot=? AND closed IS NULL',(bot,)).fetchone():checks[bot]='Waiting for prior settlement';continue
                    if sig.get('direction') not in ('UP','DOWN') or not sig.get('signal_id') or sig.get('ticker')!=ticker:checks[bot]=sig.get('reason','Waiting for entry');continue
                    if not prices or not prices['live'] or prices['spread']>.05+1e-9 or close-now<90:checks[bot]='Waiting for fresh quote / spread / time';continue
                    side=sig.get('side');px=prices[side][0]
                    if not 1<=px<100:checks[bot]='No usable offer';continue
                    cash=self.cash(db,bot)
                    if cash<STAKE:checks[bot]='Insufficient $10 paper cash';continue
                    q=STAKE//(px+fee(px));cost=q*(px+fee(px));maxgain=q*100-cost
                    if not q or maxgain<LOCK_GAIN:checks[bot]='Price too high for $5 net target';continue
                    db.execute('INSERT INTO trades(bot,ticker,side,entered,closes,qty,entry,cost,entry_fee) VALUES(?,?,?,?,?,?,?,?,?)',(bot,ticker,side,now,close,q,px,cost,fee(px)*q));checks[bot]='Entered '+side.upper()+' · $'+format(cost/100,'.2f')
                    exitpx=prices[side][1];marks[bot]={'pnl':(q*(exitpx-fee(exitpx))-cost)/100,'exit':exitpx,'peak':0,'at':now}
            self.last_checks=checks
            self.cache=self.summary(db,now,ticker,marks,checks)
    @staticmethod
    def cash(db,bot):
        r=db.execute('SELECT COALESCE(SUM(CASE WHEN closed IS NULL THEN -cost ELSE pnl END),0) FROM trades WHERE bot=?',(bot,)).fetchone();return START+r[0]
    @staticmethod
    def close(db,r,now,px,exit_fee,reason):
        proceeds=px*r['qty']-exit_fee
        db.execute('UPDATE trades SET closed=?,exit=?,exit_fee=?,proceeds=?,pnl=?,reason=? WHERE bot=? AND ticker=? AND closed IS NULL',(now,px,exit_fee,proceeds,proceeds-r['cost'],reason,r['bot'],r['ticker']))
    def pending(self,now):
        if not self.path:return []
        with closing(self.connect()) as db:
            keys=[r[0] for r in db.execute('SELECT DISTINCT ticker FROM trades WHERE closed IS NULL AND closes<=?',(now,))]
        self.last_settle={k:v for k,v in self.last_settle.items() if k in keys}
        keys=sorted(keys,key=lambda k:self.last_settle.get(k,0))[:5]
        for k in keys:self.last_settle[k]=now
        return keys
    def grade(self,ticker,outcome,now):
        if outcome not in ('yes','no') or not self.path:return
        with closing(self.connect()) as db,db:
            for r in db.execute('SELECT * FROM trades WHERE ticker=? AND closed IS NULL AND closes<=?',(ticker,now)).fetchall():self.close(db,r,now,100 if r['side']==outcome else 0,0,'Official settlement · '+outcome.upper())
    def summary(self,db,now,ticker,marks,checks):
        seen=db.execute('SELECT COUNT(*) FROM markets WHERE closes<=?',(now,)).fetchone()[0];out=[]
        for bot,label in BOTS.items():
            a=db.execute('SELECT COUNT(*) n, COALESCE(SUM(closed IS NOT NULL),0) closed, COALESCE(SUM(pnl>0),0) wins, COALESCE(SUM(pnl),0) pnl FROM trades WHERE bot=?',(bot,)).fetchone()
            expired=db.execute('SELECT COUNT(*) FROM trades WHERE bot=? AND closes<=?',(bot,now)).fetchone()[0]
            r=db.execute('SELECT * FROM trades WHERE bot=? AND closed IS NULL',(bot,)).fetchone();mark=marks.get(bot);cash=self.cash(db,bot);pnl=a['pnl'];
            pos=dict(ticker=r['ticker'],side=r['side'],qty=r['qty'],entry=r['entry'],cost=r['cost']/100,max_gain=(100*r['qty']-r['cost'])/100,closes=r['closes'],mark=mark) if r else None
            last=db.execute('SELECT ticker,side,pnl,reason FROM trades WHERE bot=? AND closed IS NOT NULL ORDER BY closed DESC LIMIT 1',(bot,)).fetchone()
            out.append(dict(id=bot,label=label,cash=cash/100,realized=pnl/100,balance=(START+pnl)/100,equity=(START+pnl)/100+(mark['pnl'] if r and mark else 0) if not r or mark else None,entries=a['n'],closed=a['closed'],wins=a['wins'],skipped=max(0,seen-expired),position=pos,last=dict(last) if last else None,status=checks.get(bot,'Waiting for valid setup')))
        return dict(at=now,status='Paper challenge collecting',ticker=ticker,observed_closed=seen,bots=out)
    def snapshot(self):return self.cache
    def export(self):
        if not self.path:raise ValueError('Challenge not initialized')
        with closing(self.connect()) as db:
            cur=db.execute('SELECT * FROM trades ORDER BY entered,bot');f=io.StringIO();w=csv.writer(f);w.writerow([x[0] for x in cur.description]);w.writerows(cur);return f.getvalue().encode()
