"""Experimental EMA5/13 + ATR closed-bar alerts, adapted from the supplied Pine logic.
Read-only data and paper positions. No order placement. BTC levels are not contract prices.
"""
from datetime import datetime
from pathlib import Path
from decimal import Decimal, ROUND_CEILING
import json, math

MIN_BARS=30
SEP_ATR=.05

def num(x):
    try:
        v=float(x);return v if math.isfinite(v) else None
    except (ValueError,TypeError,OverflowError):return None

def annotate(rows,step):
    out=[];last=None;fast=slow=atr=None;n=0;trs=[]
    for raw in rows:
        b=dict(raw);t=b['t'];c=b['c']
        if last is None or t-last['t']!=step:
            last=None;fast=slow=atr=None;n=0;trs=[]
        pf,ps=fast,slow
        fast=c if fast is None else fast+(c-fast)*2/6
        slow=c if slow is None else slow+(c-slow)*2/14
        tr=max(b['h']-b['l'],abs(b['h']-last['c']),abs(b['l']-last['c'])) if last else b['h']-b['l']
        if atr is None:
            trs.append(tr)
            if len(trs)==14:atr=sum(trs)/14
        else:atr=(13*atr+tr)/14
        n+=1;side=None;raw_side=None
        if n>=MIN_BARS and atr is not None and atr>0 and pf is not None:
            if pf<=ps and fast>slow and c>b['o']:raw_side='up'
            elif pf>=ps and fast<slow and c<b['o']:raw_side='down'
            if raw_side and abs(fast-slow)>=SEP_ATR*atr:side=raw_side
        b.update(ema5=fast,ema13=slow,atr14=atr,ema_count=n,ema_signal=side,ema_raw=raw_side)
        if side:
            sl=b['l']-.5*atr if side=='up' else b['h']+.5*atr
            risk=abs(c-sl);sign=1 if side=='up' else -1
            b.update(btc_ref=c,btc_stop=sl,btc_tp1=c+sign*risk,btc_tp2=c+sign*2*risk,btc_target=c+sign*3*risk)
        out.append(b);last=b
    return out

def signal(rows,state,now,step=60,max_age=10):
    m=state.get('market') or {};b=state.get('benchmark') or {};q=state.get('quote') or {};ticker=m.get('ticker');last=rows[-1] if rows else {}
    result=dict(direction='WAIT',reason='Waiting for fresh benchmark and market',at=now,ticker=ticker,step=step,fast=last.get('ema5'),slow=last.get('ema13'),atr=last.get('atr14'))
    def wait(reason):return dict(result,reason=reason)
    try:left=datetime.fromisoformat(m['close_time'].replace('Z','+00:00')).timestamp()-now
    except (KeyError,ValueError,TypeError,AttributeError):return result
    result['left']=left
    if not ticker or not ticker.startswith('KXBTC15M-') or not 0<left<=900 or state.get('market_error') or state.get('feed')!='Streaming BRTI' or not 0<=now-state.get('market_at',0)<=15 or not 0<=now-b.get('source_at',0)<=5:return result
    end=int(now//step)*step
    if last.get('t')!=end-step or last.get('ema_count',0)<MIN_BARS:return wait(f'Need {MIN_BARS} contiguous completed {step}s candles')
    if left<90:return wait('Less than 90 seconds left; new scalp blocked')
    if not last.get('ema_signal'):return wait('Weak EMA separation; crossover filtered' if last.get('ema_raw') else 'Waiting for EMA5/13 crossover + candle confirmation')
    # Fresh closed-bar signal only. No late entries on old crossovers.
    if now-end>max_age or end<now+left-900:return wait('Crossover expired or predates contract')
    side='yes' if last['ema_signal']=='up' else 'no'
    bid=num(q.get('yes_bid_dollars'));ask=num(q.get('yes_ask_dollars'));price=num(b.get('price'))
    if q.get('ticker')!=ticker or not 0<=now-q.get('at',0)<=5 or bid is None or ask is None or not 0<bid<=ask<1 or ask-bid>.05+1e-9:return wait('Crossover found; waiting for fresh quote / spread ≤ 5¢')
    offer=ask if side=='yes' else 1-bid
    if offer+.01>=1:return wait('Insufficient price room after slippage')
    if price is None or not min(last['btc_stop'],last['btc_target'])<price<max(last['btc_stop'],last['btc_target']):return wait('BTC reference stop or target already reached')
    return dict(result,direction='UP' if side=='yes' else 'DOWN',side=side,reason='EMA5/13 cross + closed candle + ATR separation',setup='EMA5/13 + ATR14',setup_time=last['t'],offer=offer,spread=ask-bid,signal_id=f'ema:{step}:{ticker}:{side}:{last["t"]}',**{k:last[k] for k in ('btc_ref','btc_stop','btc_tp1','btc_tp2','btc_target')})

def fee(p):
    x=Decimal(str(p));return float((Decimal('.07')*x*(1-x)).quantize(Decimal('.01'),rounding=ROUND_CEILING))

class Trial:
    def __init__(self):self.path=None;self.rows={};self.error=''
    def load(self,path):
        path=Path(path)
        if self.path==path:return
        self.path=path;self.rows={};self.error=''
        try:
            if path.exists():
                for line in path.read_text().splitlines():
                    r=json.loads(line);self.rows[r['signal_id']]=r
        except (OSError,ValueError,KeyError):self.error='Trial journal load failed'
    def write(self,r):
        if self.error:return
        try:
            self.path.parent.mkdir(parents=True,exist_ok=True)
            with self.path.open('a') as f:f.write(json.dumps(r,allow_nan=False)+'\n')
            self.rows[r['signal_id']]=r
        except OSError:self.error='Trial journal write failed'
    def update(self,s,state,now,exit_check=None):
        m=state.get('market') or {};q=state.get('quote') or {};b=state.get('benchmark') or {};ticker=m.get('ticker');bid=num(q.get('yes_bid_dollars'));ask=num(q.get('yes_ask_dollars'));price=num(b.get('price'))
        bench_fresh=bool(state.get('feed')=='Streaming BRTI' and 0<=now-b.get('source_at',0)<=5 and price is not None)
        fresh=bool(bench_fresh and ticker and q.get('ticker')==ticker and 0<=now-q.get('at',0)<=5 and bid is not None and ask is not None and 0<bid<=ask<1 and not state.get('market_error') and 0<=now-state.get('market_at',0)<=15)
        for r in list(self.rows.values()):
            if r['status']!='open':continue
            if now>=r['close'] or now>r['due']+15:self.write(dict(r,status='unpriced',exit_time=now));continue
            reason=r.get('exit_trigger')
            if not reason and bench_fresh and ticker==r['ticker']:
                if price<=r['btc_stop'] if r['side']=='yes' else price>=r['btc_stop']:reason='BTC stop'
                elif price>=r['btc_target'] if r['side']=='yes' else price<=r['btc_target']:reason='BTC target'
            if not reason and fresh and ticker==r['ticker'] and exit_check:reason=exit_check(r)
            if not reason and s.get('side') and s['side']!=r['side'] and s.get('ticker')==r['ticker']:reason='Opposite signal'
            if not reason and now>=r['due']:reason='60s time exit'
            if reason and not r.get('exit_trigger'):
                r=dict(r,exit_trigger=reason);self.write(r)
            if reason and fresh and ticker==r['ticker']:
                exit_price=round(max(0,(bid if r['side']=='yes' else 1-ask)-.01),6)
                fees=fee(r['entry'])+fee(exit_price);delta=price-r['btc_entry'];correct=int(delta>0 if r['side']=='yes' else delta<0)
                self.write(dict(r,status='closed',exit_time=now,exit_price=exit_price,btc_exit=price,direction_correct=correct,fees=fees,pnl=round(exit_price-r['entry']-fees,4)))
        ident=s.get('signal_id')
        if not (ident and s['direction'] in ('UP','DOWN') and fresh and ident not in self.rows and not self.error):return
        if any(r['status']=='open' for r in self.rows.values()):return
        entry=round(s['offer']+.01,6)
        self.write(dict(signal_id=ident,ticker=ticker,side=s['side'],entry=entry,btc_entry=price,entered=now,due=now+60,close=now+s['left'],status='open',setup=s['setup'],btc_stop=s['btc_stop'],btc_target=s['btc_target']))
    def summary(self):
        closed=sorted((r for r in self.rows.values() if r['status']=='closed'),key=lambda x:x['exit_time']);n=len(closed);equity=peak=dd=0
        for r in closed:
            equity+=r['pnl'];peak=max(peak,equity);dd=max(dd,peak-equity)
        return dict(count=n,wins=sum(r['pnl']>0 for r in closed),correct=sum(r['direction_correct'] for r in closed),pnl=round(equity,4),drawdown=round(dd,4),open=sum(r['status']=='open' for r in self.rows.values()),unpriced=sum(r['status']=='unpriced' for r in self.rows.values()),signals=len(self.rows),error=self.error)
