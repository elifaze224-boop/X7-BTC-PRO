"""Official BRTI history via authenticated, read-only Kalshi passthrough."""
import json, math, time
from datetime import datetime, timezone
import requests

HOURS = 48

def ticks(response):
    # Only parse published price/time pairs under the documented payload envelope.
    envelope=response.get('data', {})
    root=envelope.get('payload') if isinstance(envelope,dict) else None
    if root is None: raise ValueError('Missing CF payload')
    def walk(node):
        if isinstance(node,str):
            try: node=json.loads(node)
            except (ValueError,TypeError): return
        if isinstance(node,list):
            for v in node: yield from walk(v)
        elif isinstance(node,dict):
            if 'value' in node and ('time' in node or 'timestamp' in node):
                ident=node.get('id',node.get('index_id',node.get('indexId')))
                if ident not in (None,'BRTI','values/BRTI'): return
                try:
                    raw=node.get('time',node.get('timestamp'))
                    try:
                        t=float(raw); t=t/1000 if t>1e11 else t
                    except (TypeError,ValueError):
                        dt=datetime.fromisoformat(str(raw).replace('Z','+00:00'))
                        if dt.tzinfo is None:return
                        t=dt.timestamp()
                    p=float(node['value'])
                    if math.isfinite(t) and math.isfinite(p) and t>0 and p>0: yield t,p
                except (TypeError,ValueError,OverflowError): pass
                return
            for v in node.values(): yield from walk(v)
    # Select the last observed value at each exact timestamp, avoid double counting.
    return sorted(dict(walk(root)).items())

def candles(response,now,lower=None,upper=None):
    bars={}; seconds={}; lo=max(int(now//60)-HOURS*60,lower if lower is not None else -math.inf)
    for t,p in ticks(response):
        k=int(t//60)
        if k<lo or k>=int(now//60) or (upper is not None and k>=upper):continue
        b=bars.setdefault(k,dict(o=p,h=p,l=p,c=p,first=t,last=t,count=0,source='BRTI REST'))
        b.update(h=max(b['h'],p),l=min(b['l'],p),c=p,last=t)
        seconds.setdefault(k,set()).add(int(t))
    for k,b in bars.items():b['count']=len(seconds[k])
    return {k:b for k,b in bars.items() if valid(k,b)}

def valid(k,b):
    return b['first']<=k*60+3 and b['last']>=k*60+56 and b['count']>=45

def run(base,sign,bars,state,lock,invalidate,fast_history=None):
    def fetch(path,params,lower=None,upper=None):
        r=requests.get(base+path,params=params,headers=sign('/trade-api/v2'+path),timeout=(8,35));r.raise_for_status()
        payload=r.json(); now=time.time()
        if fast_history is not None and (lower is None or lower*60>=now-4*3600):
            pairs=ticks(payload)
            with lock:fast_history(pairs,now)
        return candles(payload,now,lower,upper)
    def publish(rows):
        with lock:
            for k,b in rows.items():
                if k not in bars or not valid(k,bars[k]):bars[k]=b
            invalidate()
            n=sum(1 for k,b in bars.items() if k<int(time.time()//60) and valid(k,b))
            state['history_status']['candles']=n
    def status(**kw):
        with lock:state['history_status']={**state.get('history_status',{}),**kw}
    def reason(exc):
        if isinstance(exc,requests.HTTPError) and exc.response is not None:return 'HTTP '+str(exc.response.status_code)
        return type(exc).__name__
    status(message='Fetching latest official BRTI candles',hours_done=0,hours_total=HOURS,candles=0,errors=0)
    # Recent window first so indicators can become ready before older history finishes.
    try:
        recent=fetch('/cfbenchmarks/values',{'id':'BRTI'});publish(recent)
        status(message='Recent BRTI loaded' if recent else 'No complete recent candles returned')
    except Exception as e:status(message='Recent BRTI unavailable: '+reason(e))
    basehour=int(time.time()//3600)*3600; failures=0; success=0
    for h in range(1,HOURS+1):
        start=basehour-h*3600; k=start//60
        try:
            stamp=datetime.fromtimestamp(start,timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
            rows=fetch('/cfbenchmarks/history/values',{'id':'BRTI','timespan':'HOUR','timestamp':stamp},k,k+60)
            publish(rows); success+=bool(rows)
            if not rows:failures+=1
            status(message='Backfilling official BRTI history',hours_done=h,errors=failures)
        except Exception as e:
            failures+=1; err=reason(e);status(message='History request unavailable: '+err,hours_done=h,errors=failures)
            if err in ('HTTP 401','HTTP 403') or failures>=4 and not success:break
        time.sleep(.6)
    status(message=('Historical backfill finished' if not failures else 'Backfill partial; missing data not fabricated'),errors=failures)
    # Repair recent gaps after startup, after a disconnect or delayed publication.
    while True:
        time.sleep(60)
        try:
            last=int(time.time()//60)-1
            with lock:missing=any(k not in bars or not valid(k,bars[k]) for k in range(last-21,last+1))
            if missing or fast_history is not None:
                rows=fetch('/cfbenchmarks/values',{'id':'BRTI'});publish(rows)
                status(recent_status='Recent gap repair checked' if rows else 'Recent history returned no complete candles')
        except Exception as e:status(recent_status='Recent gap repair unavailable: '+reason(e))
