"""V25 independent paper-only BTC wallet. All thresholds experimental.
Uses completed BRTI candles, executed flow, resting depth, and a settlement model.
No real orders. No forced trades. No changes to V24 records.
"""
import csv,io,json,sqlite3,math
from contextlib import closing
from datetime import datetime
from zoneinfo import ZoneInfo
from challenge import Challenge, quote_prices, fee, START, STAKE, TARGET, LOCK_GAIN, heavy_push
from ema_strategy import num
from momentum import fresh

STOP=-600; DAILY=1000; LOSS_STREAK=3; TRAIL=150
ET=ZoneInfo('America/New_York')
LABELS={'trend':'5m trend','structure':'1m structure','marker':'30s BUY/SELL','rsi':'30s RSI momentum','coinbase':'Coinbase executed flow','kalshi':'Kalshi executed flow','book':'Resting order imbalance','retest':'Breakout / retest + 10s','pricing':'Strike / pricing / liquidity'}

def date_key(t):return datetime.fromtimestamp(t,ET).date().isoformat()

def recent(frames,step,now,count):
    rows=(frames.get(str(step)) or {}).get('rows') or []
    r=rows[-count:]; end=int(now//step)*step
    if len(r)!=count or any(x.get('t')!=end-step*(count-i) for i,x in enumerate(r)):return []
    if any(any(num(x.get(k)) is None for k in ('o','h','l','c')) for x in r):return []
    return r

def side_value(v,side):
    v=num(v);return (v if side=='yes' else 100-v) if v is not None and 0<=v<=100 else None

def direction(row):
    a,b,r=(num(row.get(k)) for k in ('e9','e21','rsi'))
    if any(x is None for x in (a,b,r)):return None
    return 'yes' if a>b and r>50 else 'no' if a<b and r<50 else None

def flow_ok(flows,venue,side):
    w=(flows.get(venue) or {}).get('windows') or {}
    vals=[side_value((w.get(str(s)) or {}).get('pct'),side) for s in (10,30,60)]
    counts=[(w.get(str(s)) or {}).get('count') or 0 for s in (10,30,60)]
    return bool(flows.get('fresh') and all(x is not None for x in vals) and all(n>=k for n,k in zip(counts,(3,5,8))) and vals[0]>=60 and vals[1]>=55 and vals[2]>=60 and vals[0]>=vals[2]-5)

def orderbook(state,now,ticker,side,prices):
    f=state.get('flow') or {};b=f.get('book') or {};q=state.get('quote') or {}
    if not prices or f.get('ticker')!=ticker or not fresh(now,b.get('at'),8) or f.get('book_error'):return None
    y,n,yp,np,ys,ns=[num(b.get(k)) for k in ('yes','no','yes_best','no_best','yes_best_size','no_best_size')]
    bid,ask=num(q.get('yes_bid_dollars')),num(q.get('yes_ask_dollars'))
    if any(x is None for x in (y,n,yp,np,ys,ns,bid,ask)) or min(y,n,ys,ns)<=0 or not 0<yp<1 or not 0<np<1:return None
    # Reject asynchronous book/quote disagreement; only use top-level displayed quantity.
    if abs(yp-bid)>1e-6 or abs(1-np-ask)>1e-6:return None
    return {'pct':100*(y if side=='yes' else n)/(y+n),'entry_size':int(ns if side=='yes' else ys),'exit_size':int(ys if side=='yes' else ns)}

def breakout_retest(rows,fast,side,now):
    # Six completed candles establish the level; subsequent completed candles confirm
    # breakout, retest and recovery. No use of a forming candle or future samples.
    if len(rows)<10 or len(fast)<2:return None
    sign=1 if side=='yes' else -1
    for i in range(len(rows)-2,max(5,len(rows)-5),-1):
        prior=rows[i-6:i];br=rows[i]
        if len(prior)!=6:continue
        level=(max(x['h'] for x in prior) if side=='yes' else min(x['l'] for x in prior))
        rng=sum(x['h']-x['l'] for x in prior)/6
        tol=max(.5,rng*.2)
        if sign*(br['c']-level)<tol or sign*(br['c']-br['o'])<=0:continue
        for j in range(i+1,len(rows)):
            rt=rows[j];probe=rt['l'] if side=='yes' else rt['h']
            if abs(probe-level)>tol or sign*(rt['c']-level)<0:continue
            if any(sign*(x['c']-level)<0 for x in rows[i+1:]):continue
            a,b=fast[-2:]
            if b['t']<rt['t']+30 or b['t']+10>now:continue
            if sign*(b['c']-a['c'])<=0 or sign*(b['c']-b['o'])<=0 or sign*(b['c']-level)<tol:continue
            if sign*(b['c']-level)>max(3*rng,3*tol):continue
            return {'level':level,'breakout_at':br['t'],'retest_at':rt['t'],'trigger_at':b['t']}
    return None

def assess(frames,rows30,state,pivot,flows,model,now,prices,budget):
    m=state.get('market') or {};ticker=m.get('ticker'); bench=state.get('benchmark') or {}
    checks={k:False for k in LABELS};out={'checks':checks,'score':0,'side':None,'values':{},'qty':0,'reason':'Waiting for fresh data'}
    if not prices or not prices['live'] or not fresh(now,bench.get('source_at'),5):return out
    try:close=datetime.fromisoformat(m['close_time'].replace('Z','+00:00')).timestamp()
    except (KeyError,ValueError,TypeError,AttributeError):return out
    if not 0<close-now<=900:return out
    f=dict(frames);f['30']={'rows':rows30}
    r30=recent(f,30,now,12);r5=recent(f,300,now,1);r1=recent(f,60,now,6);r10=recent(f,10,now,2)
    last=r30[-1] if r30 else {};trend=direction(r5[-1]) if r5 else None
    mark=next((x for x in reversed(r30[-4:]) if x.get('ema_signal') in ('up','down')),None)
    side=('yes' if mark['ema_signal']=='up' else 'no') if mark else trend
    if side is None:return dict(out,reason='No recent directional setup')
    sign=1 if side=='yes' else -1;out['side']=side;v=out['values'];price=num(bench.get('price'))
    checks['trend']=trend==side
    if r1:
        a,b=r1[:3],r1[3:]
        checks['structure']=bool(sign*(max(x['h'] for x in b)-max(x['h'] for x in a))>0 and sign*(min(x['l'] for x in b)-min(x['l'] for x in a))>0 and direction(b[-1])==side)
    # Pivot is recorded as context, not a mandatory vote in the new strategy.
    p=pivot or {};v['pivot']=('Overdue / ignored' if p.get('overdue') else p.get('next_side','Unavailable')) if p.get('ready') else 'Unavailable'
    if mark and mark['t']+30>=close-900 and price is not None:
        fast,slow,sl,tp=[num(mark.get(k)) for k in ('ema5','ema13','btc_stop','btc_target')]
        a,b=num(last.get('ema5')),num(last.get('ema13'))
        if all(x is not None for x in (fast,slow,sl,tp,a,b)):
            # Cancel when any subsequent completed candle or current price has crossed a reference bound.
            low,high=sorted((sl,tp));after=[x for x in r30 if x['t']>mark['t']]
            checks['marker']=bool(sign*(a-b)>0 and low<price<high and all(x['l']>low and x['h']<high for x in after))
    rsi=num(last.get('rsi'));prev=num(r30[-2].get('rsi')) if r30 else None;v['rsi']=rsi
    checks['rsi']=bool(rsi is not None and prev is not None and sign*(rsi-50)>=2 and sign*(rsi-prev)>0)
    for venue in ('coinbase','kalshi'):
        checks[venue]=bool(flows.get('ticker')==ticker and fresh(now,flows.get('at'),5) and flow_ok(flows,venue,side))
        v[venue]=side_value((((flows.get(venue) or {}).get('windows') or {}).get('60') or {}).get('pct'),side)
    book=orderbook(state,now,ticker,side,prices);v['book_pct']=book['pct'] if book else None
    checks['book']=bool(book and book['pct']>=60)
    rt=breakout_retest(r30,r10,side,now);checks['retest']=bool(rt);v['retest']=rt
    px=prices[side][0];qty=budget//(px+fee(px)) if 1<=px<100 else 0
    # Do not pretend to fill beyond visible top-of-book liquidity. A full simulated
    # position must also have enough displayed opposite-side depth to exit at entry.
    if book:qty=min(qty,book['entry_size'],book['exit_size'])
    else:qty=0
    cost=qty*(px+fee(px));gain=qty*100-cost
    stress=num(model.get(side+'_stress_edge'));v.update(stress=stress,entry=px,qty=qty,max_gain=gain/100,strike_distance=num(model.get('distance')),remaining=close-now)
    checks['pricing']=bool(model.get('ready') and model.get('ticker')==ticker and fresh(now,model.get('at'),5) and stress is not None and stress>=.05-1e-9 and prices['spread']<=.04+1e-9 and close-now>=90 and qty>0 and gain>=LOCK_GAIN)
    out.update(score=sum(checks.values()),qty=qty,reason='Nine confirmations aligned' if all(checks.values()) else 'Waiting: '+', '.join(LABELS[k] for k,x in checks.items() if not x))
    return out

class Precision(Challenge):
    def init(self,path):
        if self.path==path:return
        super().init(path)
        try:
            with closing(self.connect()) as db,db:
                db.execute('CREATE TABLE IF NOT EXISTS evaluations(ticker TEXT PRIMARY KEY, at REAL, side TEXT, score INTEGER, checks TEXT, values_json TEXT, reason TEXT)')
        except Exception:self.path=None;raise
    def risk(self,db,now):
        # Today's realized net P&L plus worst-case new cost must stay within $10.
        today=date_key(now)
        day_start=datetime.combine(datetime.fromtimestamp(now,ET).date(),datetime.min.time(),ET).timestamp()
        rows=db.execute('SELECT pnl,closed FROM trades WHERE bot=? AND closed>=? AND closed<=? ORDER BY closed DESC',('v25',day_start,now)).fetchall()
        pnl=sum(r['pnl'] for r in rows);streak=0
        for r in rows:
            if r['pnl']<0:streak+=1
            else:break
        return {'date':today,'daily_pnl':pnl,'loss_streak':streak,'budget':max(0,min(STAKE,DAILY+pnl,self.cash(db,'v25'))),'paused':pnl<=-DAILY or streak>=LOSS_STREAK}
    def scan(self,path,frames,rows,state,pivot,flows,model,now):
        try:self.init(path);self._precision(frames,rows,state,pivot,flows,model,now);self.error=''
        except (sqlite3.Error,OSError,ValueError,TypeError,KeyError,OverflowError,AttributeError) as exc:
            self.error='Precision unavailable: '+type(exc).__name__;self.cache=dict(self.cache,status=self.error,at=None)
    def _precision(self,frames,rows,state,pivot,flows,model,now):
        m=state.get('market') or {};ticker=m.get('ticker');close=opened=None
        try:close=datetime.fromisoformat(m['close_time'].replace('Z','+00:00')).timestamp();opened=datetime.fromisoformat(m['open_time'].replace('Z','+00:00')).timestamp()
        except (KeyError,ValueError,TypeError,AttributeError):pass
        active=bool(ticker and ticker.startswith('KXBTC15M-') and close and opened and max(opened,close-900)<=now<close and not state.get('market_error') and fresh(now,state.get('market_at'),15))
        prices=quote_prices(state,now) if active else None
        mark=None;reason='Waiting for market';status='WAIT';rsi=rows[-1].get('rsi') if rows and rows[-1].get('t')==int(now//30)*30-30 else None
        with closing(self.connect()) as db,db:
            if active:db.execute('INSERT OR IGNORE INTO markets VALUES(?,?,?,?)',(ticker,opened,close,now))
            r=db.execute('SELECT * FROM trades WHERE bot=? AND closed IS NULL',('v25',)).fetchone()
            self.monitor.prune({'v25:'+r['ticker']} if r else set())
            if r:
                if r['ticker']==ticker and prices and now<r['closes']:
                    px=prices[r['side']][1];pnl=(px-fee(px))*r['qty']-r['cost'];depth=orderbook(state,now,ticker,r['side'],prices)
                    executable=bool(depth and depth['exit_size']>=r['qty'])
                    peak=max(r['peak'],pnl) if executable else r['peak'];mark={'pnl':pnl/100,'peak':peak/100,'at':now,'executable':executable}
                    if peak>r['peak']:db.execute('UPDATE trades SET peak=? WHERE bot=? AND ticker=?',(peak,'v25',ticker))
                    warning=self.monitor.evaluate({'signal_id':'v25:'+ticker,'side':r['side'],'ticker':ticker},flows,rsi,state,now)
                    exit_reason=('Stop trigger −$6' if pnl<=STOP else 'Net $10 target' if pnl>=TARGET else 'Trailing profit protection' if peak>=LOCK_GAIN and pnl<=max(LOCK_GAIN,peak-TRAIL) and pnl<peak else 'Confirmed opposing flow' if warning['exit'] else 'Net $5+ · $10 target infeasible' if pnl>=LOCK_GAIN and r['qty']*100-r['cost']<TARGET else None)
                    # Persist a triggered exit until it is executable or the contract settles.
                    if r['reason'] and r['reason'].startswith('PENDING: '):exit_reason=r['reason'][9:]
                    if exit_reason and not executable:
                        db.execute('UPDATE trades SET reason=? WHERE bot=? AND ticker=?',('PENDING: '+exit_reason,'v25',ticker))
                    # An exit cannot be guaranteed at the stop or target. Require full
                    # displayed bid depth; a later mark or official settlement may be worse.
                    if exit_reason and executable:
                        self.close(db,r,now,px,fee(px)*r['qty'],exit_reason);reason=exit_reason;status='CLOSED';mark=None
                    else:reason=('Exit trigger · insufficient bid depth' if exit_reason else 'Strong aligned push' if heavy_push(flows,r['side']) else warning['status']);status='OPEN'
                else:reason='Awaiting fresh price or official settlement';status='OPEN'
            risk=self.risk(db,now)
            d=assess(frames,rows,state,pivot,flows,model,now,prices,risk['budget'])
            if active:
                db.execute('''INSERT INTO evaluations VALUES(?,?,?,?,?,?,?) ON CONFLICT(ticker) DO UPDATE SET at=excluded.at,side=excluded.side,score=excluded.score,checks=excluded.checks,values_json=excluded.values_json,reason=excluded.reason WHERE excluded.score>evaluations.score''',(ticker,now,d['side'],d['score'],json.dumps(d['checks']),json.dumps(d['values'],allow_nan=False),d['reason']))
                if status not in ('OPEN','CLOSED'):
                    if db.execute('SELECT 1 FROM trades WHERE bot=? AND ticker=?',('v25',ticker)).fetchone():reason='Already traded this contract';status='WAIT'
                    elif risk['paused'] or risk['budget']<=0:reason='Daily loss / streak pause until midnight ET';status='PAUSED'
                    elif d['score']==len(LABELS):
                        side=d['side'];qty=d['qty'];px=prices[side][0];cost=qty*(px+fee(px))
                        if 0<cost<=risk['budget']:
                            db.execute('INSERT INTO trades(bot,ticker,side,entered,closes,qty,entry,cost,entry_fee) VALUES(?,?,?,?,?,?,?,?,?)',('v25',ticker,side,now,close,qty,px,cost,fee(px)*qty));status='OPEN';reason='Nine confirmations · entered '+side.upper();exit_px=prices[side][1];mark={'pnl':((exit_px-fee(exit_px))*qty-cost)/100,'peak':0,'at':now,'executable':True}
                    else:reason=d['reason'];status='PREPARE' if d['score']>=6 else 'WAIT'
            # Each contract contributes at most one best-score research record.
            a=db.execute('SELECT COUNT(*) n,COALESCE(SUM(closed IS NOT NULL),0) closed,COALESCE(SUM(pnl>0),0) wins,COALESCE(SUM(pnl),0) pnl FROM trades WHERE bot=?',('v25',)).fetchone()
            seen=db.execute('SELECT COUNT(*) FROM markets WHERE closes<=?',(now,)).fetchone()[0]
            expired=db.execute('SELECT COUNT(*) FROM trades WHERE bot=? AND closes<=?',('v25',now)).fetchone()[0]
            r=db.execute('SELECT * FROM trades WHERE bot=? AND closed IS NULL',('v25',)).fetchone()
            last=db.execute('SELECT ticker,side,pnl,reason FROM trades WHERE bot=? AND closed IS NOT NULL ORDER BY closed DESC LIMIT 1',('v25',)).fetchone()
            # Bound aggregation cost over long-running service; lifetime totals above retained.
            evaluation_rows=db.execute('SELECT checks,score FROM evaluations ORDER BY at DESC LIMIT 672').fetchall();blocked={k:0 for k in LABELS}
            for x in evaluation_rows:
                for k,v in json.loads(x['checks']).items():
                    if k in blocked and not v:blocked[k]+=1
            cash=self.cash(db,'v25');pnl=a['pnl'];risk=self.risk(db,now)
            pos=dict(ticker=r['ticker'],side=r['side'],qty=r['qty'],entry=r['entry'],cost=r['cost']/100,max_gain=(100*r['qty']-r['cost'])/100,mark=mark,closes=r['closes']) if r else None
            self.cache=dict(at=now,status=status,reason=reason,detail=d,labels=LABELS,blocked=blocked,diagnostic_n=len(evaluation_rows),observed_closed=seen, risk=dict(date=risk['date'],daily_pnl=risk['daily_pnl']/100,loss_streak=risk['loss_streak'],budget=risk['budget']/100,paused=risk['paused']),bots=[dict(id='v25',label='D · Precision V25',cash=cash/100,realized=pnl/100,balance=(START+pnl)/100,equity=(START+pnl)/100+(mark['pnl'] if r and mark else 0) if not r or mark else None,entries=a['n'],closed=a['closed'],wins=a['wins'],skipped=max(0,seen-expired),position=pos,last=dict(last) if last else None,status=reason)])
    def export_evaluations(self):
        if not self.path:raise ValueError('Not initialized')
        with closing(self.connect()) as db:
            cur=db.execute('SELECT * FROM evaluations ORDER BY at');f=io.StringIO();w=csv.writer(f);w.writerow([x[0] for x in cur.description]);w.writerows(cur);return f.getvalue().encode()
