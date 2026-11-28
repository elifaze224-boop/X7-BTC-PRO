#!/usr/bin/env python3
"""Local read-only X7 BTC dashboard. No trading endpoints or credentials in browser."""
import asyncio, base64, getpass, json, math, os, threading, time, webbrowser, csv, sqlite3, shutil
from reliability import Supervisor, Reliability, feed_status, atomic_json
SUP=Supervisor()
RELIABILITY=Reliability()
from challenge import Challenge
CHALLENGE=Challenge()
from precision import Precision
PRECISION=Precision()
from datetime import datetime, timezone
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote
import requests, websockets
from pivot_projection import projection, HISTORY
from order_flow import run as run_order_flow, stream_trades
from advanced_flow import book_stream, spot_stream
from brti_history import run as run_history, valid as valid_history_bar
from scalp_chart import ScalpChart
from smc import evaluate, Journal
from signal_assistant import signal as smc_signal
from ema_strategy import annotate as ema_annotate, signal as ema_signal, Trial
from confluence import evaluate as confluence_evaluate, prepared as prepared_evaluate
from research import Research
from learning import Learning
LEARNING=Learning()
from momentum import pressure, ExitMonitor
EXIT_MONITOR=ExitMonitor()
SHADOW_MONITOR=ExitMonitor()
MOMENTUM={}
RESEARCH=Research()
POLL_SIGNALS={}
PREPARE_MEMORY={}
EMA_TRIALS={step:Trial() for step in (60,10,30)}
CONF_TRIALS={name:Trial() for name in ('flow30','confluence30','prepare30','exit30')}
from probability import estimate, Tracker
from performance import worker as performance_worker, forward as performance_forward, export_csv
from pricing import evaluate as pricing_evaluate, ValueResearch
VALUE=ValueResearch()
from weather_research import WeatherResearch
WEATHER=WeatherResearch()
from multi_market import MultiMarket
MULTI=MultiMarket()
CITY_WEATHER={"CHI":WeatherResearch("CHI"),"MIA":WeatherResearch("MIA")}
PROB=Tracker()
PROB_TICKS={}
PAPER=Journal()
SMC_STATE={}
SCALP=ScalpChart()
PIVOT_CACHE = {"minute": None, "value": None}
CHART_CACHE = {"rows": []}
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa, ed25519

ROOT=Path(__file__).resolve().parent
BASE='https://external-api.kalshi.com/trade-api/v2'
WS='wss://external-api-ws.kalshi.com/trade-api/ws/v2'
LOCK=threading.RLock()
STATE={'market':None,'market_at':0,'benchmark':None,'feed':'Not connected','market_error':'','quote':None}
BARS={}; PENDING={}; RESULTS={}
LOG=ROOT/'observations.csv'

def num(x):
    try:
        v=float(x); return v if math.isfinite(v) else None
    except (ValueError,TypeError): return None

def stamp(x):
    return datetime.fromisoformat(x.replace('Z','+00:00')).timestamp()

def get(path,params=None):
    r=requests.get(BASE+path,params=params,timeout=8); r.raise_for_status(); return r.json()

def auth(key_id,key,path='/trade-api/ws/v2'):
    ts=str(int(time.time()*1000)); msg=(ts+'GET'+path).encode()
    if isinstance(key,rsa.RSAPrivateKey):
        sig=key.sign(msg,padding.PSS(mgf=padding.MGF1(hashes.SHA256()),salt_length=32),hashes.SHA256())
    elif isinstance(key,ed25519.Ed25519PrivateKey): sig=key.sign(msg)
    else: raise ValueError('Unsupported key type')
    return {'KALSHI-ACCESS-KEY':key_id,'KALSHI-ACCESS-TIMESTAMP':ts,'KALSHI-ACCESS-SIGNATURE':base64.b64encode(sig).decode()}

def select(markets,now):
    active=[m for m in markets if m.get('open_time') and m.get('close_time') and stamp(m['open_time'])<=now<stamp(m['close_time']) and m.get('status') in ('active','open')]
    return min(active,key=lambda m:stamp(m['close_time']),default=None)

def ema(a,n):
    v=sum(a[:n])/n
    for x in a[n:]: v+=(x-v)*2/(n+1)
    return v

def technical(now):
    # Completed, contiguous one-minute BRTI candles only. No volume is supplied.
    last=int(now//60)-1; rows=[]
    while last in BARS and len(rows)<180:
        b=BARS[last]
        if b['first']>last*60+3 or b['last']<last*60+56 or b['count']<45: break
        rows.append(b); last-=1
    rows.reverse(); n=len(rows)
    if n<22: return {'ready':False,'bars':n}
    c=[b['c'] for b in rows]; d=[y-x for x,y in zip(c,c[1:])]; gains=[max(x,0) for x in d]; losses=[max(-x,0) for x in d]
    g=sum(gains[:14])/14; l=sum(losses[:14])/14
    for x,y in zip(gains[14:],losses[14:]): g=(g*13+x)/14; l=(l*13+y)/14
    rsi=50 if g==l==0 else 100 if l==0 else 100-100/(1+g/l)
    tr=[max(b['h']-b['l'],abs(b['h']-a['c']),abs(b['l']-a['c'])) for a,b in zip(rows,rows[1:])]
    atr=sum(tr[:14])/14
    for t in tr[14:]: atr=(atr*13+t)/14
    hi=max(b['h'] for b in rows[-13:-1]); lo=min(b['l'] for b in rows[-13:-1]); b=rows[-1]
    up=b['c']>hi; down=b['c']<lo; sweep_lo=b['l']<lo and b['c']>lo; sweep_hi=b['h']>hi and b['c']<hi
    event='Bullish break' if up else 'Bearish break' if down else 'Both swept' if sweep_lo and sweep_hi else 'Low swept' if sweep_lo else 'High swept' if sweep_hi else 'None'
    movement=sum(abs(x) for x in d[-14:]); efficiency=abs(c[-1]-c[-15])/movement if movement else 0
    e9,e21=ema(c,9),ema(c,21); sign=lambda x: (x>0)-(x<0)
    score=2*sign(e9-e21)+sign(c[-1]-c[-6])+sign(c[-1]-c[-16])+(1 if rsi>55 else -1 if rsi<45 else 0)+(1 if event in ('Bullish break','Low swept') else -1 if event in ('Bearish break','High swept') else 0)
    return {'ready':True,'bars':n,'ema9':e9,'ema21':e21,'rsi':rsi,'atr':atr,'return5':c[-1]-c[-6],'return15':c[-1]-c[-16],'event':event,'efficiency':efficiency,'score':score,'bias':'Mixed / chop' if efficiency<.25 or abs(score)<4 else 'Bullish' if score>0 else 'Bearish'}

def benchmark(msg):
    if msg.get('index_id')!='BRTI':return
    raw=msg.get('data',{}); raw=json.loads(raw) if isinstance(raw,str) else raw
    p=num(raw.get('value')); ts=num(raw.get('time'))
    if p is None or ts is None:return
    t=ts/1000; now=time.time(); minute=int(t//60)
    if abs(now-t)>30:return
    avg=msg.get('avg_60s_data') or {}; final=msg.get('last_60s_windowed_average_15min') or {}
    with LOCK:
        prev=STATE['benchmark']
        if prev and t<=prev['source_at']:return
        STATE['benchmark']={'price':p,'source_at':t,'avg':num(avg.get('value')),'avg_count':avg.get('window_size'),'final':num(final.get('value')),'final_count':final.get('window_size'),'final_end':math.ceil(t/900)*900 if final else None}
        SCALP.live(t,p)
        PROB_TICKS[int(t)]=p
        for k in list(PROB_TICKS):
            if k<int(t)-120:del PROB_TICKS[k]
        b=BARS.setdefault(minute,{'o':p,'h':p,'l':p,'c':p,'first':t,'last':t,'count':0}); b.update(h=max(b['h'],p),l=min(b['l'],p),c=p,last=t,count=b['count']+1)
        for k in list(BARS):
            if k<minute-HISTORY:del BARS[k]

async def stream(key_id,key):
    with LOCK:STATE.update(feed='Reconnecting streams',quote=None,trade_flow=None,spot_flow=None,advanced_book=None)
    def invalidate():
        PIVOT_CACHE['minute']=None
        SCALP.rev+=1; SCALP.cache.clear()
    SUP.start('history',run_history,(BASE,lambda path:auth(key_id,key,path),BARS,STATE,LOCK,invalidate,SCALP.history))
    await asyncio.gather(benchmark_stream(key_id,key), stream_trades(WS,lambda:auth(key_id,key),STATE,LOCK), book_stream(WS,lambda:auth(key_id,key),STATE,LOCK), spot_stream(STATE,LOCK))

async def benchmark_stream(key_id,key):
    delay=2
    while True:
        try:
            with LOCK: STATE['feed']='Connecting'
            async with websockets.connect(WS,additional_headers=auth(key_id,key),open_timeout=12,ping_interval=20,max_queue=256) as ws:
                await ws.send(json.dumps({'id':1,'cmd':'subscribe','params':{'channels':['cfbenchmarks_value'],'index_ids':['BRTI']}}))
                delay=2
                with LOCK: STATE['feed']='Connected; waiting for BRTI'
                subscribed=None; ticker_sid=None; req=2
                while True:
                    with LOCK: active=(STATE['market'] or {}).get('ticker')
                    if active and active!=subscribed:
                        # Reconnect only the ticker subscription; wait for unsubscribe ack.
                        if ticker_sid is not None:
                            await ws.send(json.dumps({'id':req,'cmd':'unsubscribe','params':{'sids':[ticker_sid]}})); req+=1; ticker_sid=None; subscribed=None
                            while True:
                                data=json.loads(await asyncio.wait_for(ws.recv(),timeout=15))
                                if data.get('type')=='cfbenchmarks_value':benchmark(data['msg'])
                                if data.get('type')=='unsubscribed':break
                                if data.get('type')=='error':raise RuntimeError('Ticker unsubscribe failed')
                        await ws.send(json.dumps({'id':req,'cmd':'subscribe','params':{'channels':['ticker'],'market_tickers':[active]}})); req+=1; subscribed=active
                    try: data=json.loads(await asyncio.wait_for(ws.recv(),timeout=3))
                    except asyncio.TimeoutError:continue
                    typ=data.get('type'); msg=data.get('msg') or {}
                    if typ=='cfbenchmarks_value':
                        benchmark(msg)
                        with LOCK:STATE['feed']='Streaming BRTI'
                    elif typ=='subscribed' and msg.get('channel')=='ticker':ticker_sid=msg.get('sid')
                    elif typ=='ticker':
                        with LOCK:STATE['quote']={'ticker':msg.get('market_ticker'),'yes_bid_dollars':msg.get('yes_bid_dollars'),'yes_ask_dollars':msg.get('yes_ask_dollars'),'at':(num(msg.get('ts_ms')) or time.time()*1000)/1000}
                    elif typ=='error':
                        with LOCK:STATE['feed']='Subscription error '+str(msg.get('code','unknown'))
                        raise RuntimeError('Subscription error '+str(msg.get('code','unknown')))
        except Exception as exc:
            with LOCK:STATE['feed']='Disconnected: '+type(exc).__name__
            await asyncio.sleep(delay); delay=min(60,delay*2)

def observe(m,now):
    # One fixed observation per market, only if actually present near five minutes remaining.
    ticker=m['ticker']; left=stamp(m['close_time'])-now
    if not 285<=left<=300 or ticker in PENDING or ticker in RESULTS:return
    b=STATE['benchmark']; t=technical(now); strike=num(m.get('floor_strike'))
    if not b or now-b['source_at']>5 or not t['ready'] or strike is None or t['bias']=='Mixed / chop':return
    PENDING[ticker]={'ticker':ticker,'observed_utc':datetime.now(timezone.utc).isoformat(),'close_time':m['close_time'],'bias':t['bias'],'score':t['score'],'strike':strike,'brti':b['price'],'result':'','correct':''}
    save_pending()

def save_pending():
    try:
        atomic_json(LOG.parent/'pending_observations.json',PENDING)
        STATE['pending_storage_error']=''
    except OSError:STATE['pending_storage_error']='Pending journal write failed'

def restore_data():
    if LOG.exists():
        with LOG.open(newline='') as f:
            for row in csv.DictReader(f):RESULTS[row['ticker']]=row
    try:
        data=json.loads((LOG.parent/'pending_observations.json').read_text())
        if not isinstance(data,dict):raise ValueError('Invalid pending journal')
        for ticker,row in data.items():
            if ticker not in RESULTS and isinstance(row,dict) and row.get('ticker')==ticker and row.get('close_time'):
                stamp(row['close_time']);PENDING[ticker]=row
    except FileNotFoundError:pass
    except (OSError,ValueError,TypeError):STATE['pending_storage_error']='Pending journal could not be fully restored'

def settle():
    for ticker,row in list(PENDING.items()):
        if time.time()<stamp(row['close_time'])+30:continue
        try:
            m=get('/markets/'+quote(ticker,safe=''))['market']; result=m.get('result')
            if result not in ('yes','no'):continue
            with LOCK:
                row=dict(row,result=result,correct=int((row['bias']=='Bullish')==(result=='yes')))
                if ticker not in RESULTS:
                    with LOG.open('a',newline='') as f:
                        w=csv.DictWriter(f,fieldnames=list(row))
                        if f.tell()==0:w.writeheader()
                        w.writerow(row);f.flush();os.fsync(f.fileno())
                    RESULTS[ticker]=row
                PENDING.pop(ticker,None);save_pending()
        except Exception:continue

def update_confluence(rows,now):
    minute=int(now//60)
    if PIVOT_CACHE['minute']!=minute:
        PIVOT_CACHE.update(minute=minute,value=projection(BARS,now))
        CHART_CACHE['rows']=chart_history(now)
    base=ema_signal(rows,STATE,now,30)
    flow,full,details=confluence_evaluate(base,rows,STATE,PIVOT_CACHE['value'],now)
    for name,sig in (('flow30',flow),('confluence30',full)):
        trial=CONF_TRIALS[name];trial.load(LOG.parent/(name+'_v14.jsonl'));trial.update(sig,STATE,now)
        if sig.get('signal_id') not in trial.rows and sig['direction']!='WAIT':
            sig.update(direction='WAIT',side=None,signal_id=None,reason='Paper position already open or journal unavailable')
    prep,prep_details=prepared_evaluate(rows,STATE,PIVOT_CACHE['value'],now,PREPARE_MEMORY)
    trial=CONF_TRIALS['prepare30'];trial.load(LOG.parent/'prepare30_v15.jsonl');trial.update(prep,STATE,now)
    if prep.get('direction') in ('UP','DOWN') and prep.get('signal_id') not in trial.rows:
        prep.update(direction='WAIT',side=None,signal_id=None,reason='Paper position already open or journal unavailable')
    # Paired shadow entries use accepted V15 signals only. Exit variant cannot reopen the same signal.
    flows=pressure(STATE,now)
    rsi=rows[-1].get('rsi') if rows and rows[-1].get('t')==int(now//30)*30-30 else None
    open_rows=[r for r in trial.rows.values() if r['status']=='open']
    EXIT_MONITOR.prune({r['signal_id'] for r in open_rows})
    warning=EXIT_MONITOR.evaluate(open_rows[0],flows,rsi,STATE,now) if open_rows else {'status':'IDLE','at':now,'reasons':[]}
    shadow=CONF_TRIALS['exit30'];shadow.load(LOG.parent/'exit30_v17.jsonl')
    SHADOW_MONITOR.prune({r['signal_id'] for r in shadow.rows.values() if r['status']=='open'})
    def exit_check(r):
        w=SHADOW_MONITOR.evaluate(r,flows,rsi,STATE,now)
        return 'V17 sustained opposing flow' if w['exit'] else None
    shadow.update(prep,STATE,now,exit_check=exit_check)
    MOMENTUM.update(flows=flows,warning=warning)
    return prep,prep_details

def poll():
    SUP.start('learning',LEARNING.run,(LOG.parent/'x7_research.sqlite3',))
    SUP.start('weather-NYC',WEATHER.run,(get,LOG.parent/'x7_weather.sqlite3'))
    for city,worker in CITY_WEATHER.items():
        SUP.start('weather-'+city,worker.run,(get,LOG.parent/f'x7_weather_{city.lower()}.sqlite3'))
    SUP.start('crypto',MULTI.run,(get,LOG.parent/'x7_multi.sqlite3'))
    SUP.start('performance',performance_worker,(get,BARS,STATE,LOCK))
    SUP.start('orderbook-poll',run_order_flow,(get,STATE,LOCK))
    ticker=None; end=0; next_settle=0
    while True:
        try:
            now=time.time()
            if ticker is None or now>=end:
                m=select(get('/markets',{'series_ticker':'KXBTC15M','status':'open','limit':100}).get('markets',[]),time.time())
                ticker=m['ticker'] if m else None; end=stamp(m['close_time']) if m else 0
            else:m=get('/markets/'+quote(ticker,safe=''))['market']
            now=time.time()
            if m and not select([m],now):m=None;ticker=None
            with LOCK:
                STATE.update(market=m,market_at=now,market_error='')
                if m:observe(m,now)
                bench=STATE.get('benchmark')
                frames,alignment=SCALP.snapshot(now,BARS,bool(bench and now-bench['source_at']<=5 and STATE['feed']=='Streaming BRTI'))
                SMC_STATE.update(evaluate(frames,alignment,STATE,now),at=now)
                signals={}
                for step,trial in EMA_TRIALS.items():
                    trial.load(LOG.parent/f'ema_atr_{step}.jsonl')
                    sig=ema_signal(ema_annotate(frames[str(step)]['rows'],step),STATE,now,step)
                    trial.update(sig,STATE,now)
                    if sig.get('signal_id') not in trial.rows and sig['direction']!='WAIT':
                        sig.update(direction='WAIT',side=None,reason='Paper position already open or journal unavailable',signal_id=None)
                    signals[step]=sig
                rows30=ema_annotate(frames['30']['rows'],30)
                primary,details=update_confluence(rows30,now)
                POLL_SIGNALS.update(at=now,ticker=ticker,primary=primary,details=details,shadow=signals[10])
                CHALLENGE.scan(LOG.parent/'x7_challenge.sqlite3',rows30,STATE,PIVOT_CACHE['value'],MOMENTUM['flows'],now)
                RESEARCH.collect(LOG.parent/'x7_research.sqlite3',rows30,STATE,primary,details,{**{f'ema{k}':v for k,v in EMA_TRIALS.items()},**CONF_TRIALS},now)
                PAPER.load(LOG.parent/'paper_v7.jsonl')
                PAPER.update(SMC_STATE,STATE,now,stamp(m['close_time']) if m else None)
                PROB.load(LOG.parent/'probability_v9.jsonl')
                model=estimate(STATE,BARS,PROB_TICKS,now)
                PRECISION.scan(LOG.parent/'x7_precision_v25.sqlite3',frames,rows30,STATE,PIVOT_CACHE['value'],MOMENTUM['flows'],model,now)
                PROB.observe(model,now)
                VALUE.observe(LOG.parent/'x7_pricing.sqlite3',model,pricing_evaluate(model),primary,now)
            if now>=next_settle:
                settle()
                with LOCK: pending=PROB.pending(now)
                for row in pending:
                    try:
                        outcome=get('/markets/'+quote(row['ticker'],safe=''))['market'].get('result')
                        with LOCK:PROB.grade(row,outcome)
                    except Exception:continue
                with LOCK: value_pending=VALUE.pending(now)
                for vt in value_pending:
                    try:
                        outcome=get('/markets/'+quote(vt,safe=''))['market'].get('result')
                        with LOCK:VALUE.grade(vt,outcome)
                    except Exception:continue
                try:
                    with LOCK: challenge_pending=list(dict.fromkeys(CHALLENGE.pending(now)+PRECISION.pending(now)))
                    for ct in challenge_pending:
                        try:
                            outcome=get('/markets/'+quote(ct,safe=''))['market'].get('result')
                            with LOCK:
                                CHALLENGE.grade(ct,outcome,time.time())
                                PRECISION.grade(ct,outcome,time.time())
                        except Exception:continue
                except (sqlite3.Error,OSError):pass
                next_settle=now+30
            time.sleep(3)
        except Exception as exc:
            with LOCK:STATE['market_error']=type(exc).__name__
            ticker=None;time.sleep(10)

def chart_history(now):
    """Historical one-minute OHLC + completed-bar indicators. Never bridge gaps."""
    minute=int(now//60); out=[]; segment=[]; prev=None
    for k in range(minute-300,minute):
        b=BARS.get(k)
        if not b or not valid_history_bar(k,b):
            segment=[]; prev=None; continue
        segment.append(b); segment=segment[-180:]
        if k<minute-120:continue
        row={'t':k*60,'o':b['o'],'h':b['h'],'l':b['l'],'c':b['c']}
        c=[x['c'] for x in segment]
        for n in (9,21):
            row['e'+str(n)]=ema(c,n) if len(c)>=n else None
        if len(c)>=15:
            d=[y-x for x,y in zip(c,c[1:])]; g=sum(max(x,0) for x in d[:14])/14; l=sum(max(-x,0) for x in d[:14])/14
            for x in d[14:]:g=(g*13+max(x,0))/14;l=(l*13+max(-x,0))/14
            row['rsi']=50 if g==l==0 else 100 if l==0 else 100-100/(1+g/l)
        if len(segment)>=13:
            hi=max(x['h'] for x in segment[-13:-1]); lo=min(x['l'] for x in segment[-13:-1]); row.update(res=hi,sup=lo)
            sl=b['l']<lo and b['c']>lo; sh=b['h']>hi and b['c']<hi
            row['event']='Bullish break' if b['c']>hi else 'Bearish break' if b['c']<lo else 'Both swept' if sl and sh else 'Low swept' if sl else 'High swept' if sh else None
        out.append(row)
    return out

def start_background(key_id=None,key=None):
    RELIABILITY.configure(LOG.parent)
    restore_data()
    SUP.start('heartbeat',RELIABILITY.heartbeat_loop)
    SUP.start('backup',RELIABILITY.backup_loop,(LOCK,))
    if key_id:SUP.start('streams',lambda:asyncio.run(stream(key_id,key)))
    else:STATE['feed']='Public-only mode; benchmark unavailable'
    SUP.start('btc-poll',poll)

def system_status(s,now):
    b=s.get('benchmark') or {};q=s.get('quote') or {};tf=STATE.get('trade_flow') or {};sf=s.get('spot_flow') or {};ticker=(s.get('market') or {}).get('ticker')
    rows=[feed_status('BTC benchmark',b.get('source_at'),now,5,s.get('feed',''),s.get('feed')!='Streaming BRTI'),
          feed_status('BTC market scan',s.get('market_at'),now,15,s.get('market_error') or ('Market available' if ticker else 'No open market'),bool(s.get('market_error') or not ticker)),
          feed_status('BTC paper engine',POLL_SIGNALS.get('at'),now,8,'Last completed strategy scan',bool(s.get('market_error'))),
          feed_status('Kalshi quotes',q.get('at'),now,5,'Current contract' if ticker and q.get('ticker')==ticker else 'Wrong / no contract',not ticker or q.get('ticker')!=ticker),
          feed_status('Kalshi executed flow',tf.get('at'),now,3,tf.get('trades_error') or '60s window',not ticker or tf.get('ticker')!=ticker or not (tf.get('trades') or {}).get('complete')),
          feed_status('Coinbase executed flow',sf.get('at'),now,3,sf.get('status',''),not bool(sf.get('data')))]
    overview=s.get('market_overview') or {}
    for name in ('ETH','SOL'):
        data=(overview.get('crypto') or {}).get(name) or {};status=data.get('status','Waiting for scan')
        rows.append(feed_status(name+' scan',data.get('at'),now,90,status,any(x in status.lower() for x in ('unavailable','stale','waiting','no active'))))
    for city in ('NYC','CHI','MIA'):
        data=(overview.get('weather') or {}).get(city) or {};status=data.get('status','Waiting for scan')
        rows.append(feed_status(city+' weather',data.get('at'),now,300,status,not status.startswith('Collecting')))
    data=s.get('learning') or {};status=data.get('status','Waiting for research database')
    rows.append(feed_status('Learning scan',data.get('at'),now,150,status,'unavailable' in status.lower() or 'not ready' in status.lower()))
    issues={name:trial.error for name,trial in {**{f'ema{k}':v for k,v in EMA_TRIALS.items()},**CONF_TRIALS}.items() if trial.error}
    if (s.get('research') or {}).get('error'):issues['research']=s['research']['error']
    if CHALLENGE.error:issues['challenge']=CHALLENGE.error
    if PRECISION.error:issues['precision']=PRECISION.error
    if STATE.get('pending_storage_error'):issues['pending']=STATE['pending_storage_error']
    return RELIABILITY.snapshot(now)|{'workers':SUP.snapshot(),'feeds':rows,'journal_issues':issues}

def snapshot():
    with LOCK:
        now=time.time(); s=dict(STATE); s['now']=now; s['technical']=technical(now); s['sample']=len(RESULTS); s['correct']=sum(int(x['correct']) for x in RESULTS.values()); s['pending']=len(PENDING)
        minute=int(now//60)
        if PIVOT_CACHE['minute']!=minute:
            PIVOT_CACHE.update(minute=minute,value=projection(BARS,now))
            CHART_CACHE['rows']=chart_history(now)
        s['pivot']=dict(PIVOT_CACHE['value'])
        s['history_status']=dict(STATE.get('history_status') or {})
        s['chart_bars']=CHART_CACHE['rows']
        current=BARS.get(minute); bench=s.get('benchmark')
        s['chart_live']=dict(t=minute*60,**{k:current[k] for k in ('o','h','l','c')},partial=True,started_late=current['first']>minute*60+3) if current and bench and now-bench['source_at']<=5 and s['feed']=='Streaming BRTI' else None
        s['chart_frames'],s['alignment']=SCALP.snapshot(now,BARS,bool(bench and now-bench['source_at']<=5 and s['feed']=='Streaming BRTI'))
        market_ticker=(s.get('market') or {}).get('ticker')
        if market_ticker:
            flow=dict(s.get('flow') or {}) if (s.get('flow') or {}).get('ticker')==market_ticker else {'ticker':market_ticker,'book':None,'book_error':''}
            trade=s.get('trade_flow') or {}
            if trade.get('ticker')==market_ticker and now-trade.get('at',0)<=3:
                flow.update(trades=trade.get('trades'),trades_error=trade.get('trades_error',''))
            else:flow.update(trades=None,trades_error='Waiting for fresh live trade feed')
            s['flow']=flow
        s['smc']=dict(SMC_STATE) if now-SMC_STATE.get('at',0)<=8 else {}
        # Evaluate the current completed candles and fresh trade/quote state, not a cached prior contract.
        s['smc_signal']=smc_signal(evaluate(s['chart_frames'],s['alignment'],STATE,now),STATE,now)
        # Copy frame rows; never mutate the cached chart objects.
        s['chart_frames']={k:dict(v,rows=ema_annotate(v['rows'],int(k))) for k,v in s['chart_frames'].items()}
        # HTTP reads never open/close simulated positions. Only poll() does.
        cached=POLL_SIGNALS
        valid=(0<=now-cached.get('at',0)<=8 and cached.get('ticker')==market_ticker and market_ticker and not STATE.get('market_error') and STATE.get('feed')=='Streaming BRTI' and bench and 0<=now-bench.get('source_at',0)<=5 and STATE.get('market_at',0)>now-15)
        if valid:
            sig=dict(cached['primary']);s['confluence']=cached['details'];s['ema_shadow']=cached['shadow']
            if sig.get('confirm_left') is not None:
                sig['confirm_left']=max(0,sig['confirm_left']-(now-cached['at']))
                if sig['confirm_left']<=0:sig.update(direction='WAIT',side=None,signal_id=None,prepare_id=None,reason='Confirmation window expired')
            if sig.get('direction')!='WAIT':
                q=STATE.get('quote') or {}; tf=STATE.get('trade_flow') or {}; sf=STATE.get('spot_flow') or {}
                if q.get('ticker')!=market_ticker or not 0<=now-q.get('at',0)<=5 or (sig.get('direction') in ('UP','DOWN') and (tf.get('ticker')!=market_ticker or not 0<=now-tf.get('at',0)<=3 or not 0<=now-sf.get('at',0)<=3)):
                    sig.update(direction='WAIT',side=None,signal_id=None,prepare_id=None,reason='Waiting for fresh quote / flow')
            s['signal']=sig
        else:
            s['signal']={'direction':'WAIT','reason':'Waiting for fresh background scan','at':now,'ticker':market_ticker};s['confluence']={};s['ema_shadow']={'direction':'WAIT'}
        s['confluence_trials']={name:trial.summary() for name,trial in CONF_TRIALS.items()}
        s['momentum']={'flows':pressure(STATE,now),'warning':MOMENTUM.get('warning') if valid and 0<=now-(MOMENTUM.get('warning') or {}).get('at',0)<=8 else {'status':'STALE','reasons':['Waiting for background scan']}}
        s['research']=RESEARCH.summary(now)
        s['learning']=LEARNING.snapshot()
        s['ema_trial']={str(step):trial.summary() for step,trial in EMA_TRIALS.items()}
        s['paper']=PAPER.summary()
        s['probability']=estimate(STATE,BARS,PROB_TICKS,now)
        s['probability_stats']=PROB.summary()
        s['pricing']=pricing_evaluate(s['probability'])
        s['pricing_stats']=VALUE.summary(now)
        s['weather']=WEATHER.snapshot(now)
        s['market_overview']={'crypto':MULTI.snapshot(now),'weather':{'NYC':s['weather'],**{city:w.snapshot(now) for city,w in CITY_WEATHER.items()}}}
        history=s.get('performance_history') or {}
        s['performance_history']={k:v for k,v in history.items() if k!='rows'}
        s['performance_forward']=performance_forward(list(PAPER.rows.values()),list(PROB.rows.values()))
        s['challenge']=CHALLENGE.snapshot()
        s['precision']=PRECISION.snapshot()
        s['reliability']=system_status(s,now)
        s.pop('trade_flow',None)
        return s

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.split('?',1)[0] in ('/','/index.html'): body=(ROOT/'index.html').read_bytes(); typ='text/html; charset=utf-8'
        elif self.path.split('?',1)[0]=='/data':body=json.dumps(snapshot(),allow_nan=False).encode(); typ='application/json'
        elif self.path.split('?',1)[0] in ('/export/precision.csv','/export/precision-evaluations.csv'):
            kind=self.path.split('?',1)[0].split('/')[-1]
            try:body=PRECISION.export() if kind=='precision.csv' else PRECISION.export_evaluations()
            except (OSError,ValueError,sqlite3.Error):self.send_error(503);return
            self.send_response(200);self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename=x7-'+kind);self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        elif self.path.split('?',1)[0]=='/export/challenge.csv':
            try:body=CHALLENGE.export()
            except (OSError,ValueError,sqlite3.Error):self.send_error(503);return
            self.send_response(200);self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename=x7-paper-challenge.csv');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        elif self.path.split('?',1)[0]=='/export/backup.zip':
            try:
                if RELIABILITY.backup_path is None:raise FileNotFoundError()
                f=(RELIABILITY.backup_path/'latest.zip').open('rb')
            except OSError:self.send_error(503,'No completed backup yet');return
            with f:
                self.send_response(200);self.send_header('Content-Type','application/zip');self.send_header('Content-Disposition','attachment; filename=x7-research-backup.zip');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(os.fstat(f.fileno()).st_size));self.end_headers();shutil.copyfileobj(f,self.wfile)
            return
        elif self.path.split('?',1)[0] in ('/export/multi.csv','/export/weather-chi.csv','/export/weather-mia.csv'):
            kind=self.path.split('?',1)[0].split('/')[-1]
            try:body=MULTI.export() if kind=='multi.csv' else CITY_WEATHER[kind.split('-')[1].split('.')[0].upper()].export()
            except (OSError,ValueError,RuntimeError,sqlite3.Error):self.send_error(503);return
            self.send_response(200);self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename=x7-'+kind);self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        elif self.path.split('?',1)[0]=='/export/weather.csv':
            try:body=WEATHER.export()
            except (OSError,ValueError,RuntimeError,sqlite3.Error):self.send_error(503);return
            self.send_response(200);self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename=x7-weather.csv');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        elif self.path.split('?',1)[0] in ('/export/research.csv','/export/pricing.csv'):
            try:
                with LOCK: body=VALUE.export() if self.path.split('?',1)[0]=='/export/pricing.csv' else RESEARCH.export()
            except (OSError,ValueError,RuntimeError,sqlite3.Error):self.send_error(503);return
            self.send_response(200);self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename=x7-'+('pricing' if self.path.split('?',1)[0]=='/export/pricing.csv' else 'research')+'.csv');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        elif self.path.split('?',1)[0] in ('/export/scalp.csv','/export/forecast.csv','/export/history.csv','/export/ema60.csv','/export/ema10.csv','/export/ema30.csv','/export/flow30.csv','/export/confluence30.csv','/export/prepare30.csv','/export/exit30.csv'):
            kind=self.path.split('?',1)[0].split('/')[-1].split('.')[0]
            with LOCK:
                trial=EMA_TRIALS[int(kind[3:])] if kind.startswith('ema') else CONF_TRIALS.get(kind)
                body=export_csv('scalp' if trial is not None else kind,list(trial.rows.values()) if trial is not None else list(PAPER.rows.values()),list(PROB.rows.values()),STATE.get('performance_history') or {})
            self.send_response(200);self.send_header('Content-Type','text/csv; charset=utf-8');self.send_header('Content-Disposition','attachment; filename=x7-'+kind+'.csv');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        else:self.send_error(404);return
        self.send_response(200);self.send_header('Content-Type',typ);self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    def log_message(self,*args):pass

def main():
    print('X7 BTC PRO — read-only. Credentials stay on this Mac. Use a fresh, market-data-only key if available.')
    key_id=os.getenv('KALSHI_KEY_ID') or input('Kalshi API key ID (Enter for public-only mode): ').strip()
    key=None
    if key_id:
        path=os.getenv('KALSHI_KEY_FILE') or input('Private key file path (drag file here, then Enter): ').strip().strip('\"\'').replace('\\ ',' ')
        try:key=serialization.load_pem_private_key(Path(path).expanduser().read_bytes(),password=None)
        except Exception:raise SystemExit('Could not load private key. Check the original downloaded file and path.')
    start_background(key_id,key)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);url=f'http://127.0.0.1:{server.server_port}/';print('Open '+url+' — Ctrl+C stops the dashboard.');webbrowser.open(url)
    try:server.serve_forever()
    except KeyboardInterrupt:pass
    finally:server.server_close()
if __name__=='__main__':main()
