"""Experimental BRTI settlement baseline, not a calibrated probability or trade advice.
One-dollar binary payout. Zero-drift arithmetic Brownian approximation with discrete
one-second final-minute averaging; no extrapolated missing benchmark ticks.
"""
import math, json, statistics
from datetime import datetime
from pathlib import Path
from urllib.parse import quote
from decimal import Decimal, ROUND_CEILING
from brti_history import valid

MODEL='brti_zero_drift_v1'

def num(x):
    try:
        v=float(x);return v if math.isfinite(v) else None
    except (TypeError,ValueError,OverflowError):return None

def stamp(x):return datetime.fromisoformat(x.replace('Z','+00:00')).timestamp()

def fee(p):
    x=Decimal(str(p));return float((Decimal('.07')*x*(1-x)).quantize(Decimal('.01'),rounding=ROUND_CEILING))

def volatility(bars,t):
    rows=[]; k=int(t//60)-1
    while len(rows)<61 and k in bars and valid(k,bars[k]):
        p=num(bars[k].get('c'))
        if p is None or p<=0:break
        rows.append(p);k-=1
    if len(rows)<31:return None,len(rows)
    d=[a-b for a,b in zip(rows,rows[1:])]
    rms=lambda xs:math.sqrt(sum(x*x for x in xs)/len(xs))
    return max(rms(d),rms(d[:15]),0.5),len(rows)

def distribution(price,asof,end,ticks,sigma):
    # t denotes the last observed integer second. Last settlement sample = end-1.
    start=end-60; known=list(range(start,min(asof,end-1)+1));future=list(range(max(start,asof+1),end))
    if any(k not in ticks for k in known):return None
    mu=(sum(ticks[k] for k in known)+len(future)*price)/60
    if not future:return None  # await official result, do not present certainty
    # Each random-walk innovation contributes to all later final-window samples.
    weight2=sum((end-max(j,start))**2 for j in range(asof+1,end)) / 3600
    sd=sigma*math.sqrt(weight2/60)
    return mu,sd,len(known)

def estimate(state,bars,ticks,now):
    result={'ready':False,'reason':'Waiting for fresh BRTI and market','model':MODEL}
    m=state.get('market') or {};b=state.get('benchmark') or {}; ticker=m.get('ticker','')
    if not ticker.startswith('KXBTC15M-') or state.get('market_error') or now-state.get('market_at',0)>15 or state.get('feed')!='Streaming BRTI':return result
    price=num(b.get('price'));ts=num(b.get('source_at'));strike=num(m.get('floor_strike'))
    if price is None or ts is None or strike is None or price<=0 or strike<=0 or not 0<=now-ts<=3:return result
    try:end=stamp(m['close_time'])
    except (ValueError,TypeError,KeyError):return result
    # Reject incompatible series/rule types, and closing times that are not on quarter-hour.
    if end%900!=0 or not 0<end-now<=900 or m.get('strike_type') not in (None,'greater','greater_or_equal'):
        return dict(result,reason='Unsupported settlement timing or strike type')
    # The documented series is final-minute BRTI average vs opening benchmark/strike.
    sigma,n=volatility(bars,ts)
    if sigma is None:return dict(result,reason=f'Need 31 contiguous completed 1m candles ({n}/31)')
    dist=distribution(price,int(ts),int(end),ticks,sigma)
    if dist is None:return dict(result,reason='Final-minute samples incomplete or awaiting settlement')
    mu,sd,known=dist
    if sd<=0:return result
    def prob(scale):return max(.01,min(.99,.5*(1+math.erf((mu-strike)/(sd*scale*math.sqrt(2))))))
    p=prob(1); lo,hi=sorted((prob(.75),prob(1.5)))
    result.update(ready=True,reason='Experimental / uncalibrated',ticker=ticker,at=now,left=end-now,yes=p,no=1-p,low=lo,high=hi,mean=mu,sd=sd,sigma=sigma,bars=n,known=known,distance=price-strike)
    q=state.get('quote') or {};bid=num(q.get('yes_bid_dollars'));ask=num(q.get('yes_ask_dollars'))
    if q.get('ticker')!=ticker or not 0<=now-q.get('at',0)<=5 or bid is None or ask is None or not 0<bid<=ask<1:
        return dict(result,quote_status='Fresh two-sided streamed quote unavailable')
    result.update(quote_status='Streamed quote; fills not guaranteed',bid=bid,ask=ask,mid=(bid+ask)/2,spread=ask-bid)
    for side,fair,offer in [('yes',p,ask),('no',1-p,1-bid)]:
        entry=round(offer+.01,4) # assumed one-cent adverse slippage
        if entry>=1:continue
        cost=fee(entry);result[side+'_price']=offer;result[side+'_fee']=cost;result[side+'_entry']=entry
        result[side+'_edge']=fair-entry-cost
        result[side+'_stress_edge']=(lo if side=='yes' else 1-hi)-entry-cost
    return result

class Tracker:
    """Fixed 5m/30s prospective samples, separately graded; 5m paper hold to settlement."""
    def __init__(self):self.path=None;self.rows={};self.error='';self.next_retry=0
    def load(self,path):
        if self.path is not None:return
        self.path=Path(path)
        try:
            if self.path.exists():
                for line in self.path.read_text().splitlines():
                    try:
                        r=json.loads(line)
                        if r.get('model')==MODEL:self.rows[(r['ticker'],r['bucket'])]=r
                    except (ValueError,KeyError,TypeError):self.error='Skipped invalid journal row'
        except OSError:self.error='Journal load failed; session memory only'
    def save(self,r):
        self.rows[(r['ticker'],r['bucket'])]=r
        if self.path:
            try:
                with self.path.open('a') as f:f.write(json.dumps(r,allow_nan=False)+'\n')
            except OSError:self.error='Journal write failed; session memory only'
    def observe(self,p,now):
        if not p.get('ready'):return
        left=p['left']; bucket='5m' if 285<=left<=300 else '30s' if 15<=left<=30 else None
        if not bucket or (p['ticker'],bucket) in self.rows:return
        row=dict(model=MODEL,ticker=p['ticker'],bucket=bucket,at=now,close=now+left,p=p['yes'],mid=p.get('mid'),result=None,paper=None)
        # Fixed paper rule, not a trading recommendation. No compounding, 1 contract.
        if bucket=='5m' and p.get('spread',1)<=.04:
            for side in ('yes','no'):
                if p.get(side+'_stress_edge',-1)>=.05:
                    row['paper']=dict(side=side,entry=p[side+'_entry'],fee=p[side+'_fee']);break
        self.save(row)
    def pending(self,now):
        return [dict(r) for r in self.rows.values() if r['result'] is None and now>=r['close']+30][:12]
    def grade(self,row,outcome):
        key=(row['ticker'],row['bucket']); current=self.rows.get(key)
        if not current or current['result'] is not None or outcome not in ('yes','no'):return
        r=dict(current,result=outcome);self.save(r)
    def summary(self):
        groups={}; all_rows=list(self.rows.values())
        for bucket in ('5m','30s'):
            rows=[r for r in all_rows if r['bucket']==bucket and r['result'] is not None];paired=[r for r in rows if r['mid'] is not None]
            sq=lambda r,k:(r[k]-(r['result']=='yes'))**2
            bins=[]
            for i in range(5):
                xs=[r for r in rows if min(4,int(r['p']*5))==i]; n=len(xs)
                bins.append(dict(n=n,p=sum(r['p'] for r in xs)/n if n else None,actual=sum(r['result']=='yes' for r in xs)/n if n else None))
            groups[bucket]=dict(n=len(rows),paired=len(paired),brier=statistics.mean(sq(r,'p') for r in rows) if rows else None,paired_model=statistics.mean(sq(r,'p') for r in paired) if paired else None,market=statistics.mean(sq(r,'mid') for r in paired) if paired else None,bins=bins)
        papers=[r for r in all_rows if r['paper'] and r['result'] is not None]
        profits=[float(r['paper']['side']==r['result'])-r['paper']['entry']-r['paper']['fee'] for r in papers]
        return dict(groups=groups,pending=sum(r['result'] is None for r in all_rows),paper_n=len(profits),paper_pnl=sum(profits),paper_wins=sum(x>0 for x in profits),error=self.error)
