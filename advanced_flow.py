"""Independent public market feeds. No orders, account data, or trading actions."""
import asyncio, json, math, time
from collections import deque
from datetime import datetime
from decimal import Decimal, InvalidOperation
import websockets

SPOT='wss://ws-feed.exchange.coinbase.com'
WINDOW=60

def num(v):
    try:
        x=float(v)
        return x if math.isfinite(x) else None
    except (TypeError,ValueError,OverflowError):return None

def price(v):
    x=Decimal(str(v))
    if not x.is_finite() or not 0<=x<=1:raise ValueError('Invalid book price')
    return x

class Book:
    def __init__(self):
        self.levels={'yes':{},'no':{}};self.seq=None;self.started=None;self.changes={};self.heat=deque(maxlen=46);self.last_sample=None
    def apply(self,data,now):
        m=data['msg']; seq=data.get('seq');typ=data['type']
        if not isinstance(seq,int):raise ValueError('Missing book sequence')
        if typ=='orderbook_snapshot':
            levels={}
            for side in ('yes','no'):
                rows=m.get(side+'_dollars_fp',[])
                if not isinstance(rows,list):raise ValueError('Invalid book snapshot')
                d={}
                for p,q in rows:
                    p=price(p);q=Decimal(str(q))
                    if not q.is_finite() or q<0:raise ValueError('Invalid book quantity')
                    if q:d[p]=q
                levels[side]=d
            self.levels=levels;self.seq=seq;self.started=now;self.changes.clear();self.heat.clear();self.last_sample=None
        elif typ=='orderbook_delta':
            if self.seq is None or seq!=self.seq+1:raise ValueError('Book sequence gap')
            side=m['side'];p=price(m['price_dollars']);q=Decimal(str(m['delta_fp']))
            if not q.is_finite():raise ValueError('Invalid book delta')
            d=self.levels[side];new=d.get(p,Decimal(0))+q
            if new<0:raise ValueError('Negative book depth')
            if new:d[p]=new
            else:d.pop(p,None)
            self.seq=seq
            # Bucket totals by receive second; positive and negative depth changes, not cancellations.
            vals=self.changes.setdefault(int(now),[0.,0.,0.,0.]);idx=(0 if side=='yes' else 2)+(q<0);vals[idx]+=float(abs(q))
    def sample(self,now):
        if self.started is None:return None
        # Heatmap in YES price coordinates, 5-cent bands. NO bid -> complementary YES ask.
        bands=[[0.]*20,[0.]*20]
        for j,side in enumerate(('yes','no')):
            for p,q in self.levels[side].items():
                yes_p=p if j==0 else 1-p
                bands[j][min(19,int(yes_p*20))]+=float(q)
        best=[max(self.levels[s],default=None) for s in ('yes','no')]
        mid=float((best[0]+1-best[1])/2) if all(v is not None for v in best) and best[0]+best[1]<=1 else None
        bucket=int(now//2)
        if self.last_sample!=bucket:
            self.last_sample=bucket;self.heat.append({'t':now,'yes':bands[0],'no':bands[1],'mid':mid})
        self.changes={t:v for t,v in self.changes.items() if t>=int(now)-59}
        complete=now-self.started>=60
        totals=[sum(v[i] for v in self.changes.values()) for i in range(4)] if complete else None
        ref=next((r for r in reversed(self.heat) if 60<=now-r['t']<=64),None)
        move=mid-ref['mid'] if complete and mid is not None and ref and ref['mid'] is not None else None
        return {'at':now,'started':self.started,'heat':list(self.heat),'depth_changes':totals,'mid_move':move,'mid':mid}

async def book_stream(url,headers,state,lock):
    def active():
        with lock:return (state.get('market') or {}).get('ticker')
    def publish(ticker,data=None,status='Connecting live book'):
        with lock:state['advanced_book']={'ticker':ticker,'data':data,'status':status,'at':time.time()}
    delay=2
    while True:
        ticker=active()
        if not ticker:publish(None);await asyncio.sleep(1);continue
        b=Book();publish(ticker)
        try:
            async with websockets.connect(url,additional_headers=headers(),open_timeout=12,ping_interval=10,ping_timeout=10,max_queue=1024) as ws:
                await ws.send(json.dumps({'id':1,'cmd':'subscribe','params':{'channels':['orderbook_delta'],'market_tickers':[ticker]}}))
                deadline=time.monotonic()+15;last=0
                while active()==ticker:
                    try:raw=await asyncio.wait_for(ws.recv(),1)
                    except asyncio.TimeoutError:raw=None
                    now=time.time()
                    if raw is not None:
                        d=json.loads(raw);typ=d.get('type');m=d.get('msg') or {}
                        if typ=='error':raise ValueError('Book subscription rejected')
                        if typ in ('orderbook_snapshot','orderbook_delta') and m.get('market_ticker')==ticker:
                            b.apply(d,now);delay=2
                    if b.started is None and time.monotonic()>deadline:raise TimeoutError('No snapshot')
                    if time.monotonic()-last>=1:
                        publish(ticker,b.sample(now),'Live order-book updates' if b.started else 'Waiting for snapshot');last=time.monotonic()
        except Exception as exc:
            publish(ticker,None,'Book reconnecting: '+type(exc).__name__);await asyncio.sleep(delay);delay=min(30,delay*2)
        else:publish(ticker,None,'Switching contract')

class SpotWindow:
    def __init__(self):self.started=None;self.last_id=None;self.rows={};self.heartbeat_at=None
    def match(self,m,now):
        i=int(m['trade_id']); q=num(m.get('size'));p=num(m.get('price')); side=m.get('side')
        t=datetime.fromisoformat(m['time'].replace('Z','+00:00')).timestamp()
        if q is None or p is None or q<=0 or p<=0 or side not in ('buy','sell') or abs(now-t)>15:raise ValueError('Invalid or delayed spot trade')
        if self.last_id is not None and i<=self.last_id:return
        if self.last_id is not None and i!=self.last_id+1:raise ValueError('Spot trade ID gap')
        self.last_id=i
        # Coinbase Exchange reports maker side; aggressor is opposite.
        if self.started is not None and t>=self.started:self.rows[i]=(t,'buy' if side=='sell' else 'sell',q,p)
    def heartbeat(self,m,now):
        t=datetime.fromisoformat(m['time'].replace('Z','+00:00')).timestamp()
        if abs(now-t)>10:raise ValueError('Delayed spot heartbeat')
        i=int(m['last_trade_id'])
        if self.last_id is None:self.last_id=i
        if i>self.last_id:raise ValueError('Missing spot matches')
        if self.started is None:self.started=now
        self.heartbeat_at=now
    def sample(self,now):
        if self.heartbeat_at is None or now-self.heartbeat_at>5:return None,'Waiting for fresh heartbeat'
        self.rows={k:v for k,v in self.rows.items() if v[0]>now-60}
        remain=max(0,math.ceil(60-(now-self.started)))
        if remain:return None,f'BTC spot warming up: {remain}s'
        rows=[r for r in self.rows.values() if r[0]<=now];buy=sum(q for t,s,q,p in rows if s=='buy');sell=sum(q for t,s,q,p in rows if s=='sell')
        windows={}
        for seconds in (10,30,60):
            subset=[r for r in rows if r[0]>now-seconds];y=sum(q for t,s,q,p in subset if s=='buy');n=sum(q for t,s,q,p in subset if s=='sell')
            windows[str(seconds)]=dict(pct=100*y/(y+n) if y+n else None,count=len(subset),buy=y,sell=n)
        return {'buy':buy,'sell':sell,'delta':buy-sell,'buy_pct':100*buy/(buy+sell) if buy+sell else None,'count':len(rows),'at':now,'notional':sum(q*p for t,s,q,p in rows),'windows':windows},'Live Coinbase BTC-USD trades'

async def spot_stream(state,lock):
    def publish(data,status):
        with lock:state['spot_flow']={'data':data,'status':status,'at':time.time()}
    delay=2
    while True:
        w=SpotWindow();publish(None,'Connecting Coinbase spot')
        try:
            async with websockets.connect(SPOT,open_timeout=12,ping_interval=10,ping_timeout=10,max_queue=1024) as ws:
                await ws.send(json.dumps({'type':'subscribe','product_ids':['BTC-USD'],'channels':['matches','heartbeat']}))
                last=0;deadline=time.monotonic()+12
                while True:
                    try:raw=await asyncio.wait_for(ws.recv(),1)
                    except asyncio.TimeoutError:raw=None
                    now=time.time()
                    if raw is not None:
                        m=json.loads(raw);typ=m.get('type')
                        if typ=='error':raise ValueError('Spot subscription rejected')
                        if m.get('product_id')=='BTC-USD':
                            if typ=='match':w.match(m,now)
                            elif typ=='heartbeat':w.heartbeat(m,now);delay=2
                    if w.heartbeat_at is None and time.monotonic()>deadline or w.heartbeat_at is not None and now-w.heartbeat_at>8:raise TimeoutError('No fresh spot heartbeat')
                    if time.monotonic()-last>=1:publish(*w.sample(now));last=time.monotonic()
        except Exception as exc:
            publish(None,'Spot reconnecting: '+type(exc).__name__);await asyncio.sleep(delay);delay=min(30,delay*2)
