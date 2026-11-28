"""Experimental closed-candle SMC and one-contract paper-only forward journal."""
import json, math
from pathlib import Path


def structure(rows, step, now):
    # Reset on any missing candle. Three-candle wick gaps, inversion only on close.
    end=int(now//step)*step
    segment=[]
    for b in rows:
        if segment and b['t']!=segment[-1]['t']+step: segment=[]
        segment.append(b)
    if not segment or segment[-1]['t']!=end-step:
        return dict(ready=False,zones=[],equilibrium=None,setup=None)
    zones=[]; sweep=None; shift=None; setup=None
    for i,b in enumerate(segment):
        event=b.get('event'); t=b['t']; c=b['c']
        if event in ('Low swept','High swept'):
            sweep={'side':'yes' if event=='Low swept' else 'no','t':t}; shift=None; setup=None
        if sweep and t-sweep['t']>12*step: sweep=shift=setup=None
        if sweep and t>sweep['t'] and event==('Bullish break' if sweep['side']=='yes' else 'Bearish break') and shift is None:
            shift={'side':sweep['side'],'t':t}
        if shift and event==('Bearish break' if shift['side']=='yes' else 'Bullish break'):
            sweep=shift=setup=None
        for z in zones:
            if z['status']!='active':continue
            if t-z['t']>36*step: z['status']='expired';continue
            side=z['side']; invalid=c<z['low'] if side=='yes' else c>z['high']
            if invalid:
                if z['kind']=='FVG':z.update(kind='iFVG',side='no' if side=='yes' else 'yes',t=t,retested=False)
                else:z['status']='invalid'
                continue
            if t<=z['t'] or z['retested']:continue
            touches=b['l']<=z['high'] and b['h']>=z['low']
            confirms=c>z['high'] if side=='yes' else c<z['low']
            if touches and confirms:
                z['retested']=True
                if shift and shift['side']==side and z['t']>=shift['t'] and t>shift['t']:
                    setup={'side':side,'t':t,'sweep_t':sweep['t'],'shift_t':shift['t'],'kind':z['kind'],'low':z['low'],'high':z['high']}
        if i>=2:
            a=segment[i-2]
            if b['l']>a['h']:zones.append(dict(kind='FVG',side='yes',low=a['h'],high=b['l'],t=t,status='active',retested=False))
            elif b['h']<a['l']:zones.append(dict(kind='FVG',side='no',low=b['h'],high=a['l'],t=t,status='active',retested=False))
        if setup and t-setup['t']>step:setup=None
    recent=segment[-20:]; high=max(b['h'] for b in recent);low=min(b['l'] for b in recent)
    return dict(ready=len(segment)>=3,zones=[z for z in zones if z['status']=='active'][-12:],equilibrium=(high+low)/2 if len(recent)==20 else None,range_high=high,range_low=low,sweep=sweep,shift=shift,setup=setup)


def evaluate(frames, alignment, state, now):
    models={k:structure(v['rows'],int(k),now) for k,v in frames.items()}
    fast=models.get('10',{}); setup=fast.get('setup'); m=state.get('market') or {}; q=state.get('quote') or {}; trade=state.get('trade_flow') or {}; t=trade.get('trades') or {}; b=state.get('benchmark') or {}
    ticker=m.get('ticker'); side=setup['side'] if setup else None; bias='Bullish' if side=='yes' else 'Bearish'
    checks=dict(sweep=bool(fast.get('sweep')),shift=bool(fast.get('shift')),retest=bool(setup),trend=bool(side and all(alignment.get(k,{}).get('bias')==bias for k in ('60','300'))),flow=False,quote=False)
    pct=t.get('yes_pct'); known=(t.get('yes') or 0)+(t.get('no') or 0); unknown=t.get('unknown') or 0
    checks['flow']=bool(side and ticker and trade.get('ticker')==ticker and 0<=now-trade.get('at',0)<=3 and t.get('complete') and 0<=now-t.get('window_end',0)<=3 and known>=20 and unknown==0 and pct is not None and (pct>=60 if side=='yes' else pct<=40))
    bid=number(q.get('yes_bid_dollars')); ask=number(q.get('yes_ask_dollars'))
    checks['quote']=bool(ticker and q.get('ticker')==ticker and 0<=now-q.get('at',0)<=5 and bid is not None and ask is not None and 0<bid<=ask<1 and ask-bid<=.05+1e-9)
    live=bool(b and state.get('feed')=='Streaming BRTI' and 0<=now-b.get('source_at',0)<=5 and ticker and not state.get('market_error') and 0<=now-state.get('market_at',0)<=15)
    return dict(frames=models,checks=checks,side=side if live else None,ready=bool(live and all(checks.values())),setup=setup if live else None,live=live)


def number(x):
    try:
        n=float(x);return n if math.isfinite(n) else None
    except (ValueError,TypeError):return None


class Journal:
    """One hypothetical trade per market, 60s hold, bid/ask + explicit costs. No orders."""
    def __init__(self): self.path=None;self.rows={};self.error=''
    def load(self,path):
        path=Path(path)
        if path==self.path:return
        self.path=path;self.rows={};self.error=''
        try:
            if path.exists():
                for line in path.read_text().splitlines():
                    row=json.loads(line);self.rows[row['ticker']]=row
        except (OSError,ValueError,KeyError):self.error='Journal load failed; recording disabled'
    def write(self,row):
        if self.error:return
        try:
            self.path.parent.mkdir(parents=True,exist_ok=True)
            with self.path.open('a') as f:f.write(json.dumps(row,allow_nan=False)+'\n')
            self.rows[row['ticker']]=row
        except OSError:self.error='Journal write failed; recording disabled'
    def update(self,model,state,now,close):
        if self.error:return
        m=state.get('market') or {};ticker=m.get('ticker');q=state.get('quote') or {}
        bid=number(q.get('yes_bid_dollars'));ask=number(q.get('yes_ask_dollars'))
        fresh=bool(ticker and q.get('ticker')==ticker and 0<=now-q.get('at',0)<=5 and bid is not None and ask is not None and 0<=bid<=ask<=1)
        for key,r in list(self.rows.items()):
            if r['status']!='open':continue
            if now>=r['close'] or now>r['due']+15:
                self.write(dict(r,status='unpriced',exit_time=now));continue
            if now>=r['due'] and fresh and key==ticker:
                raw=bid if r['side']=='yes' else 1-ask
                exit_price=max(0,raw-.01)
                self.write(dict(r,status='closed',exit_time=now,exit_price=exit_price,pnl=round(exit_price-r['entry']-.04,4)))
        if not (model['ready'] and fresh and close is not None and close-now>=90 and ticker not in self.rows):return
        if any(r['status']=='open' for r in self.rows.values()):return
        side=model['side'];raw=ask if side=='yes' else 1-bid
        entry=min(1,raw+.01)
        if entry>=1:return
        self.write(dict(ticker=ticker,side=side,entry=entry,entered=now,due=now+60,close=close,status='open',setup=model['setup']['kind']))
    def summary(self):
        closed=[r for r in self.rows.values() if r['status']=='closed']; wins=sum(r['pnl']>0 for r in closed)
        return dict(count=len(closed),wins=wins,pnl=round(sum(r['pnl'] for r in closed),4),open=sum(r['status']=='open' for r in self.rows.values()),unpriced=sum(r['status']=='unpriced' for r in self.rows.values()),recent=sorted(self.rows.values(),key=lambda r:r['entered'],reverse=True)[:5],error=self.error)
