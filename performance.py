"""V10: read-only chronological settlement backtest and forward journal analytics."""
import csv, io, math, time
from datetime import datetime, timezone
from probability import volatility, distribution, fee, num, stamp
from brti_history import valid

THRESHOLDS=(.03,.05,.08)

def metrics(rows):
    rows=sorted(rows,key=lambda r:r['time']); values=[r['pnl'] for r in rows]
    total=peak=dd=0.; equity=[]; pos=neg=0.; wins=0
    for v in values:
        total+=v; peak=max(peak,total);dd=max(dd,peak-total);equity.append(round(total,4))
        pos+=max(v,0);neg+=max(-v,0);wins+=v>0
    n=len(values)
    return dict(n=n,wins=wins,pnl=round(total,4),win_rate=wins/n if n else None,avg=total/n if n else None,pf=pos/neg if neg else None,drawdown=round(dd,4),equity=equity[-300:],equity_base=equity[-301] if len(equity)>300 else 0)

def by_group(rows,key):
    return {k:metrics([r for r in rows if r[key]==k]) for k in sorted({r[key] for r in rows})}

def annotate(r):
    hour=datetime.fromtimestamp(r['time'],timezone.utc).hour
    return dict(r,utc_window='00–08 UTC' if hour<8 else '08–16 UTC' if hour<16 else '16–24 UTC')

def forward(scalps,forecasts):
    a=[];b=[]
    for r in scalps:
        if r.get('status')=='closed' and num(r.get('pnl')) is not None:
            a.append(annotate(dict(time=r['exit_time'],side=r['side'],pnl=r['pnl'],setup=r.get('setup','unknown'))))
    for r in forecasts:
        p=r.get('paper')
        if p and r.get('result') in ('yes','no'):
            b.append(annotate(dict(time=r['close'],side=p['side'],pnl=float(p['side']==r['result'])-p['entry']-p['fee'])))
    return dict(scalp=metrics(a),settlement=metrics(b),scalp_side=by_group(a,'side'),scalp_setup=by_group(a,'setup'),scalp_window=by_group(a,'utc_window'),settlement_side=by_group(b,'side'),settlement_window=by_group(b,'utc_window'),unpriced=sum(r.get('status')=='unpriced' for r in scalps),open=sum(r.get('status')=='open' for r in scalps),pending=sum(r.get('result') is None and bool(r.get('paper')) for r in forecasts))

def candidate(m,bars,quotes):
    try:
        end=int(stamp(m['close_time'])); at=end-300; strike=num(m['floor_strike']); ticker=m['ticker']; outcome=m['result']
        if not ticker.startswith('KXBTC15M-') or outcome not in ('yes','no') or end%900 or strike is None or strike<=0 or m.get('strike_type') not in ('greater','greater_or_equal',None):return None
        if stamp(m['open_time'])>at:return None
        k=at//60-1; b=bars.get(k)
        if not b or not valid(k,b):return None
        price=num(b['c']); sigma,n=volatility(bars,at)
        if price is None or price<=0 or sigma is None:return None
        d=distribution(price,int(b['last']),end,{},sigma)
        if not d:return None
        mu,sd,_=d
        if sd<=0:return None
        def prob(scale):return max(.01,min(.99,.5*(1+math.erf((mu-strike)/(sd*scale*math.sqrt(2))))))
        p=prob(1); lo,hi=sorted((prob(.75),prob(1.5)))
        q=quotes.get((ticker,at)); bid,ask=q if q else (None,None)
        return dict(ticker=ticker,time=at,result=outcome,p=p,lo=lo,hi=hi,bid=bid,ask=ask,price=price,strike=strike,sigma=sigma)
    except (KeyError,TypeError,ValueError,OverflowError):return None

def trade(r,threshold,mode='stress'):
    bid,ask=r['bid'],r['ask']
    if bid is None or ask is None or not 0<bid<=ask<1 or ask-bid>.04+1e-9:return None
    for side,offer,fair in [('yes',ask,r['lo'] if mode=='stress' else r['p']),('no',1-bid,1-r['hi'] if mode=='stress' else 1-r['p'])]:
        entry=round(offer+.01,4)
        if entry>=1:continue
        cost=fee(entry)
        if fair-entry-cost+1e-10>=threshold:return dict(time=r['time']+300,ticker=r['ticker'],side=side,entry=entry,fee=cost,pnl=round(float(side==r['result'])-entry-cost,4))
    return None

def score(rows):
    n=len(rows);paired=[r for r in rows if r['bid'] is not None and r['ask'] is not None and 0<r['bid']<=r['ask']<1]
    brier=lambda rs,fn:sum((fn(r)-float(r['result']=='yes'))**2 for r in rs)/len(rs) if rs else None
    return dict(n=n,paired=len(paired),accuracy=sum((r['p']>=.5)==(r['result']=='yes') for r in rows)/n if n else None,brier=brier(rows,lambda r:r['p']),paired_model=brier(paired,lambda r:r['p']),market=brier(paired,lambda r:(r['bid']+r['ask'])/2))

def evaluate(rows,cut):
    rows=sorted(rows,key=lambda r:r['time']); train=[r for r in rows if r['time']<cut];test=[r for r in rows if r['time']>=cut]
    def run(rs,t,mode='stress'):return metrics([v for r in rs if (v:=trade(r,t,mode)) is not None])
    variants=[dict(threshold=t,train=run(train,t),test=run(test,t)) for t in THRESHOLDS]
    eligible=[v for v in variants if v['train']['n']>=10]
    chosen=max(eligible,key=lambda v:(v['train']['pnl'],-v['threshold'])) if eligible else None
    return dict(train=score(train),test=score(test),variants=variants,chosen=chosen,fixed=run(test,.05),baseline=run(test,.05,'central'),cut=cut)

def fetch_markets(get,start,end):
    rows={};cursor=None
    for _ in range(4):
        args=dict(series_ticker='KXBTC15M',min_close_ts=start,max_close_ts=end,limit=1000,mve_filter='exclude')
        if cursor:args['cursor']=cursor
        p=get('/markets',args)
        for m in p['markets']:
            if m.get('result') in ('yes','no'):rows[m['ticker']]=m
        nxt=p.get('cursor')
        if not nxt:return sorted(rows.values(),key=lambda m:stamp(m['close_time']))
        if nxt==cursor:break
        cursor=nxt
    raise ValueError('Incomplete market pagination')

def fetch_quotes(get,markets):
    out={};errors=0
    for i in range(0,len(markets),16):
        batch=markets[i:i+16]; ends={m['ticker']:int(stamp(m['close_time']))-300 for m in batch}
        try:
            p=get('/markets/candlesticks',dict(market_tickers=','.join(ends),start_ts=min(ends.values())-60,end_ts=max(ends.values()),period_interval=1,include_latest_before_start='false'))
            for m in p['markets']:
                ticker=m['market_ticker'];at=ends.get(ticker)
                for c in m['candlesticks']:
                    if c.get('end_period_ts')!=at:continue
                    bid=num((c.get('yes_bid') or {}).get('close_dollars'));ask=num((c.get('yes_ask') or {}).get('close_dollars'))
                    if bid is not None and ask is not None and 0<bid<=ask<1:out[(ticker,at)]=(bid,ask)
        except Exception:errors+=1
        time.sleep(.15)
    return out,errors

def worker(get,bars,state,lock):
    # Frozen historical window per run; refresh only every 15 minutes, never on browser polling.
    while True:
        try:
            end=int(time.time()//900)*900-900;start=end-48*3600;cut=start+32*3600
            with lock:local={k:dict(v) for k,v in bars.items() if k*60<end}
            if len(local)<31:
                with lock:state['performance_history']={'status':'Waiting for BRTI history (31+ complete candles needed)'}
                time.sleep(20);continue
            markets=fetch_markets(get,start,end)
            # Only request quotes for markets with a valid pre-decision benchmark window.
            viable=[m for m in markets if candidate(m,local,{}) is not None]
            quotes,errors=fetch_quotes(get,viable)
            rows=[r for m in viable if (r:=candidate(m,local,quotes)) is not None]
            result=dict(evaluate(rows,cut),status='Historical snapshot; missing data excluded',start=start,end=end,markets=len(markets),eligible=len(rows),quote_errors=errors,rows=rows)
            with lock:state['performance_history']=result
            time.sleep(900 if len(rows)>=30 else 60)
        except Exception as exc:
            with lock:state['performance_history']={'status':'History request failed: '+type(exc).__name__}
            time.sleep(60)

def export_csv(kind,scalps,forecasts,historical):
    if kind=='scalp':rows=scalps
    elif kind=='forecast':rows=[dict({k:v for k,v in r.items() if k!='paper'},**{'paper_'+k:v for k,v in (r.get('paper') or {}).items()}) for r in forecasts]
    else:rows=historical.get('rows',[])
    if not rows:return b'no_data\n'
    cols=sorted({k for r in rows for k in r});buf=io.StringIO();w=csv.DictWriter(buf,fieldnames=cols);w.writeheader();w.writerows(rows);return buf.getvalue().encode()
