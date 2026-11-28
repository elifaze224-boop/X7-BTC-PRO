"""X7 V17 experimental executed-flow acceleration and paper exit warnings.
No real orders. Overlapping windows are descriptive, not independent evidence.
"""
from ema_strategy import num

MIN_COUNTS={10:3,30:5,60:5}

def fresh(now,at,limit):
    at=num(at);return at is not None and 0<=now-at<=limit

def venue(data):
    out={}
    for sec,count in MIN_COUNTS.items():
        w=(data.get('windows') or {}).get(str(sec)) or {};p=num(w.get('pct'));n=w.get('count') or 0
        out[str(sec)]={'pct':p if p is not None and 0<=p<=100 and n>=count and not w.get('unknown') else None,'count':n}
    a,b,c=[out[str(i)]['pct'] for i in (10,30,60)]
    trend='Insufficient trades'
    if all(v is not None for v in (a,b,c)):
        trend='Buying strengthening' if a>=b>=c and a-c>=10 else 'Selling strengthening' if a<=b<=c and c-a>=10 else 'Mixed / stable'
    return {'windows':out,'trend':trend,'delta':a-c if a is not None and c is not None else None}

def pressure(state,now):
    m=state.get('market') or {};ticker=m.get('ticker');k=state.get('trade_flow') or {};t=k.get('trades') or {};c=state.get('spot_flow') or {};d=c.get('data') or {}
    active=bool(ticker and not state.get('market_error') and fresh(now,state.get('market_at'),15))
    ko=active and k.get('ticker')==ticker and t.get('complete') and fresh(now,k.get('at'),3) and fresh(now,t.get('window_end'),3)
    co=fresh(now,c.get('at'),3) and fresh(now,d.get('at'),3)
    return {'at':now,'ticker':ticker,'coinbase':venue(d if co else {}),'kalshi':venue(t if ko else {}),'fresh':bool(ko and co)}

def against(p,side):
    a,b,c=[p['windows'][str(i)]['pct'] for i in (10,30,60)]
    if any(v is None for v in (a,b,c)):return False
    # Opposite majority on short window plus >=10 point deterioration versus trailing 60s.
    return (a<=45 and a<=b and c-a>=10) if side=='yes' else (a>=55 and a>=b and a-c>=10)

class ExitMonitor:
    def __init__(self):self.memory={}
    def evaluate(self,row,flows,rsi,state,now):
        ident=row['signal_id'];side=row['side'];b=state.get('benchmark') or {};q=state.get('quote') or {}
        valid=flows['fresh'] and flows['ticker']==row['ticker'] and state.get('feed')=='Streaming BRTI' and fresh(now,b.get('source_at'),5) and q.get('ticker')==row['ticker'] and fresh(now,q.get('at'),5)
        out={'at':now,'ticker':row['ticker'],'id':ident,'side':side,'status':'MONITOR','reasons':[],'exit':False}
        if not valid:
            self.memory.pop(ident,None);return dict(out,status='STALE',reasons=['Waiting for fresh flow / benchmark / quotes'])
        a=against(flows['coinbase'],side);k=against(flows['kalshi'],side)
        rsi=num(rsi);r=bool(rsi is not None and (rsi<50 if side=='yes' else rsi>50))
        reasons=[label for flag,label in ((a,'Coinbase pressure reversing'),(k,'Kalshi pressure reversing'),(r,'RSI on opposing side of 50')) if flag]
        strong=a and k;prev=self.memory.get(ident)
        start=prev if strong and prev is not None and 0<=now-prev[1]<=8 else (now,now)
        if strong:self.memory[ident]=(start[0],now)
        else:self.memory.pop(ident,None)
        confirm=strong and now-start[0]>=3
        return dict(out,status='EXIT_WARNING' if confirm else 'WEAKENING' if reasons else 'MONITOR',reasons=reasons,exit=confirm)
    def prune(self,ids):self.memory={k:v for k,v in self.memory.items() if k in ids}
