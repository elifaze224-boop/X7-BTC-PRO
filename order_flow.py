"""Read-only Kalshi contract order flow; REST snapshots, not BTC spot order flow."""
import math, time, asyncio, json
import websockets
from datetime import datetime
from urllib.parse import quote

INTERVAL=4
WINDOW=60

def number(x):
    try:
        v=float(x)
        return v if math.isfinite(v) else None
    except (TypeError,ValueError):return None

def levels(raw):
    result=[]
    for pair in raw or []:
        if not isinstance(pair,(list,tuple)) or len(pair)!=2:continue
        p,q=map(number,pair)
        if p is not None and q is not None and 0<=p<=1 and q>0:result.append((p,q))
    return sorted(result,reverse=True)[:5]

def book_stats(payload):
    book=payload.get('orderbook_fp')
    if not isinstance(book,dict) or not all(k in book for k in ('yes_dollars','no_dollars')):raise ValueError('Unexpected orderbook format')
    y,n=levels(book['yes_dollars']),levels(book['no_dollars'])
    a,b=sum(q for p,q in y),sum(q for p,q in n)
    def wall(side):
        if not side:return None
        p,q=max(side,key=lambda x:x[1]);return {'price':p,'size':q}
    spread=1-y[0][0]-n[0][0] if y and n else None
    return dict(yes=a,no=b,yes_pct=100*a/(a+b) if a+b else None,spread=round(spread,6) if spread is not None and spread>=-1e-8 else None,yes_wall=wall(y),no_wall=wall(n),yes_levels=len(y),no_levels=len(n),yes_best=y[0][0] if y else None,no_best=n[0][0] if n else None,yes_best_size=y[0][1] if y else None,no_best_size=n[0][1] if n else None)

class TradeWindow:
    def __init__(self):
        self.ticker=None; self.started=None; self.rows={}; self.status='Connecting trade feed'
    def reset(self,ticker=None,status='Connecting trade feed'):
        self.ticker=ticker; self.started=None; self.rows.clear(); self.status=status
    def acknowledge(self,now):
        self.started=now; self.status='Streaming trades'
    def prune(self,now):
        self.rows={k:v for k,v in self.rows.items() if v[0]>now-WINDOW}
    def ingest(self,msg,now):
        if self.started is None or msg.get('market_ticker')!=self.ticker or msg.get('is_block_trade') is True:return
        ident=msg.get('trade_id'); q=number(msg.get('count_fp')); t=number(msg.get('ts_ms'))
        t=t/1000 if t is not None else number(msg.get('ts'))
        if not ident or q is None or q<=0 or t is None or not now-WINDOW<t<=now+2 or t<self.started:return
        side=msg.get('taker_outcome_side') or msg.get('taker_side')
        self.rows.setdefault(ident,(t,side,q))
    def snapshot(self,now):
        self.prune(now)
        if self.started is None:return None,self.status
        remaining=max(0,math.ceil(WINDOW-(now-self.started)))
        if remaining:return None,f'Live trade feed warming up: {remaining}s remaining'
        yes=no=unknown=0.; count=0
        for t,side,q in self.rows.values():
            if t>now:continue
            count+=1
            if side=='yes':yes+=q
            elif side=='no':no+=q
            else:unknown+=q
        large=sorted((dict(side=side,size=q,t=t) for t,side,q in self.rows.values() if t<=now and q>=500),key=lambda r:r['t'],reverse=True)
        windows={}
        for seconds in (10,30,60):
            subset=[(side,q) for t,side,q in self.rows.values() if now-seconds<t<=now]
            y=sum(q for side,q in subset if side=='yes');n=sum(q for side,q in subset if side=='no');u=sum(q for side,q in subset if side not in ('yes','no'))
            windows[str(seconds)]=dict(pct=100*y/(y+n) if y+n and not u else None,count=len(subset),buy=y,sell=n,unknown=u)
        return dict(yes=yes,no=no,unknown=unknown,delta=yes-no,yes_pct=100*yes/(yes+no) if yes+no else None,complete=True,count=count,window_end=now,large_count=len(large),large=large[:8],windows=windows),''

async def stream_trades(ws_url,auth_headers,state,lock):
    # Independent connection: trade reconnects do not interrupt the BRTI stream.
    window=TradeWindow(); delay=2
    def active():
        with lock:return (state.get('market') or {}).get('ticker')
    def publish():
        now=time.time(); data,error=window.snapshot(now)
        with lock:
            if (state.get('market') or {}).get('ticker')==window.ticker:
                state['trade_flow']={'ticker':window.ticker,'trades':data,'trades_error':error,'at':now}
    while True:
        ticker=active()
        if not ticker:
            await asyncio.sleep(1);continue
        window.reset(ticker); publish()
        try:
            async with websockets.connect(ws_url,additional_headers=auth_headers(),open_timeout=12,ping_interval=10,ping_timeout=10,max_queue=1024) as ws:
                await ws.send(json.dumps({'id':1,'cmd':'subscribe','params':{'channels':['trade'],'market_tickers':[ticker]}}))
                deadline=time.monotonic()+15; sid=None; seq=None; last_publish=0
                while active()==ticker:
                    try: raw=await asyncio.wait_for(ws.recv(),timeout=1)
                    except asyncio.TimeoutError:raw=None
                    if raw is not None:
                        data=json.loads(raw); typ=data.get('type'); msg=data.get('msg') or {}
                        if typ=='error':raise RuntimeError('Trade subscription error')
                        if typ=='subscribed' and msg.get('channel')=='trade':
                            sid=msg.get('sid'); window.acknowledge(time.time()); delay=2; seq=None
                        elif typ=='trade' and window.started is not None and (sid is None or data.get('sid')==sid):
                            n=data.get('seq')
                            if isinstance(n,int):
                                if seq is not None and n>seq+1:
                                    window.reset(ticker);window.acknowledge(time.time())
                                if seq is None or n>seq:seq=n
                            window.ingest(msg,time.time())
                    if window.started is None and time.monotonic()>deadline:raise TimeoutError('Trade subscription acknowledgement timed out')
                    if time.monotonic()-last_publish>=.5:
                        publish();last_publish=time.monotonic()
        except Exception as exc:
            window.reset(ticker,'Trade feed reconnecting: '+type(exc).__name__);publish()
            await asyncio.sleep(delay);delay=min(30,delay*2)
        finally:
            window.reset(ticker,'Trade feed disconnected');publish()

def run(get,state,lock):
    # REST only for depth; never repeatedly download the trades window.
    while True:
        with lock:ticker=(state.get('market') or {}).get('ticker')
        if not ticker:
            with lock:state['flow']=None
            time.sleep(INTERVAL);continue
        result={'ticker':ticker,'book':None,'trades':None,'book_error':'','trades_error':'Waiting for live trade subscription'}
        try:
            started=time.time();result['book']=book_stats(get('/markets/'+quote(ticker,safe='')+'/orderbook',{'depth':5}));result['book']['at']=started
        except Exception as exc:result['book_error']=type(exc).__name__
        with lock:
            if (state.get('market') or {}).get('ticker')==ticker:state['flow']=result
        time.sleep(INTERVAL)
