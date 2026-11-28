"""Read-only Kalshi contract order flow; REST snapshots, not BTC spot order flow."""
import math, time
from datetime import datetime
from urllib.parse import quote

INTERVAL=4
MAX_PAGES=4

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
    return dict(yes=a,no=b,yes_pct=100*a/(a+b) if a+b else None,spread=round(spread,6) if spread is not None and spread>=-1e-8 else None,yes_wall=wall(y),no_wall=wall(n),yes_levels=len(y),no_levels=len(n))

def trade_stats(get,ticker,now):
    # Recompute a fixed 60-second window; deduplicate paginated trades.
    start=now-60; seen=set(); cursor=''; yes=no=unknown=0.; count=0; complete=False
    for _ in range(MAX_PAGES):
        args={'ticker':ticker,'min_ts':math.floor(start),'max_ts':math.ceil(now),'limit':1000,'is_block_trade':'false'}
        if cursor:args['cursor']=cursor
        payload=get('/markets/trades',args)
        rows=payload.get('trades')
        if not isinstance(rows,list):raise ValueError('Unexpected trades format')
        for row in rows:
            ident=row.get('trade_id'); q=number(row.get('count_fp'))
            if not ident or ident in seen or q is None or q<=0:continue
            try:t=datetime.fromisoformat(row['created_time'].replace('Z','+00:00')).timestamp()
            except (KeyError,ValueError,TypeError):continue
            if not start<=t<=now or row.get('ticker')!=ticker or row.get('is_block_trade') is True:continue
            seen.add(ident);count+=1
            side=row.get('taker_outcome_side') or row.get('taker_side')
            if side=='yes':yes+=q
            elif side=='no':no+=q
            else:unknown+=q
        next_cursor=payload.get('cursor')
        if not next_cursor:complete=True;break
        if next_cursor==cursor:break
        cursor=next_cursor
    return dict(yes=yes,no=no,unknown=unknown,delta=yes-no,yes_pct=100*yes/(yes+no) if yes+no else None,complete=complete,count=count,window_end=now)

def run(get,state,lock):
    while True:
        with lock:
            market=state.get('market') or {};ticker=market.get('ticker')
        if not ticker:
            with lock:state['flow']=None
            time.sleep(INTERVAL);continue
        result={'ticker':ticker,'book':None,'trades':None,'book_error':'','trades_error':''}
        try:
            started=time.time(); result['book']=book_stats(get('/markets/'+quote(ticker,safe='')+'/orderbook',{'depth':5}));result['book']['at']=started
        except Exception as exc:result['book_error']=type(exc).__name__
        try:result['trades']=trade_stats(get,ticker,time.time())
        except Exception as exc:result['trades_error']=type(exc).__name__
        with lock:
            if (state.get('market') or {}).get('ticker')==ticker:state['flow']=result
        time.sleep(INTERVAL)
