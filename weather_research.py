"""X7 V19: independent NYC temperature research, no orders or account access.
NWS point forecast is not the official climate measurement. Model is uncalibrated.
"""
import csv, io, json, math, re, sqlite3, threading, time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING
from pathlib import Path
from urllib.parse import quote, urlparse
from zoneinfo import ZoneInfo
import requests

SERIES='KXHIGHNY'
TZ=ZoneInfo('America/New_York')
POINT='https://api.weather.gov/points/40.779,-73.969'
OBS='https://api.weather.gov/stations/KNYC/observations/latest'
INTERVAL=120
MAX_FORECAST_AGE=6*3600
CITIES={
 'NYC':dict(series='KXHIGHNY',tz=TZ,point=POINT,obs=OBS,station=r'\bCLINYC\b|\bCentral Park\b',name='New York · Central Park'),
 'CHI':dict(series='KXHIGHCHI',tz=ZoneInfo('America/Chicago'),point='https://api.weather.gov/points/41.786,-87.752',obs='https://api.weather.gov/stations/KMDW/observations/latest',station=r'\bCLIMDW\b|\bMidway\b',name='Chicago · Midway'),
 'MIA':dict(series='KXHIGHMIA',tz=TZ,point='https://api.weather.gov/points/25.793,-80.291',obs='https://api.weather.gov/stations/KMIA/observations/latest',station=r'\bCLIMIA\b|\bMiami International\b',name='Miami · International Airport'),
}
MONTHS={m:i for i,m in enumerate('JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC'.split(),1)}

def num(x):
    try:
        v=float(x); return v if math.isfinite(v) else None
    except (TypeError,ValueError,OverflowError): return None

def timestamp(x):
    try:
        d=datetime.fromisoformat(x.replace('Z','+00:00')); return d.timestamp() if d.tzinfo else None
    except (AttributeError,ValueError,TypeError): return None

def event_date(ticker,series=SERIES):
    m=re.fullmatch(re.escape(series)+r'-(\d{2})([A-Z]{3})(\d{2})',ticker or '')
    if not m:return None
    try:return datetime(2000+int(m[1]),MONTHS[m[2]],int(m[3])).date()
    except (ValueError,KeyError):return None

def fetch_nws(url):
    if urlparse(url).scheme!='https' or urlparse(url).netloc!='api.weather.gov':raise ValueError('Unexpected NWS URL')
    r=requests.get(url,headers={'User-Agent':'X7-Weather-Research/1.0 (personal paper research)','Accept':'application/geo+json'},timeout=10,allow_redirects=False)
    if r.status_code!=200:raise RuntimeError('NWS HTTP '+str(r.status_code))
    return r.json()

def parse_forecast(data,now,tz=TZ):
    p=data['properties']; issued=timestamp(p.get('updateTime'))
    if issued is None or not 0<=now-issued<=MAX_FORECAST_AGE:raise ValueError('Forecast issuance missing or stale')
    out={}
    for row in p.get('periods',[]):
        if row.get('isDaytime') is not True or row.get('temperatureUnit')!='F':continue
        start=timestamp(row.get('startTime')); end=timestamp(row.get('endTime')); high=num(row.get('temperature'))
        if start is None or end is None or end<=now or high is None or not -50<=high<=130:continue
        local=datetime.fromtimestamp(start,tz); local_end=datetime.fromtimestamp(end,tz)
        if local.hour>12 or local_end.date()!=local.date() or local_end.hour<15:continue
        out[local.date().isoformat()]={'high':high,'issued':issued,'period_start':start,'period_end':end,'description':str(row.get('shortForecast',''))[:100]}
    if not out:raise ValueError('No usable daytime forecast')
    return out

def parse_observation(data,now):
    p=data['properties']; t=timestamp(p.get('timestamp')); temp=p.get('temperature') or {}; v=num(temp.get('value'))
    if t is None or not 0<=now-t<=7200 or v is None or temp.get('unitCode')!='wmoUnit:degC':return None
    return {'temperature_f':round(v*1.8+32,1),'at':t}

def bounds(m):
    # Exact integer settlement brackets, not ticker midpoint guessing.
    a=num(m.get('floor_strike')); b=num(m.get('cap_strike')); typ=m.get('strike_type')
    if any(x is not None and (not x.is_integer() or not -100<=x<=150) for x in (a,b)):return None
    if typ=='between' and a is not None and b is not None and a<=b:return int(a),int(b)
    if typ=='greater' and a is not None and b is None:return int(a)+1,None
    if typ=='less' and b is not None and a is None:return None,int(b)-1
    if typ=='greater_or_equal' and a is not None and b is None:return int(a),None
    if typ=='less_or_equal' and b is not None and a is None:return None,int(b)
    return None

def prob(lo,hi,mean,sigma):
    # Integer rounding interval with continuous normal forecast-error assumption.
    cdf=lambda x: .5*(1+math.erf((x-mean)/(sigma*math.sqrt(2))))
    return min(1,max(0,(1 if hi is None else cdf(hi+.5))-(0 if lo is None else cdf(lo-.5))))

def fee(p):
    x=Decimal(str(p)); return float((Decimal('.07')*x*(1-x)).quantize(Decimal('.01'),rounding=ROUND_CEILING))

def evaluate(m,forecasts,now,city="NYC"):
    cfg=CITIES[city];event=m.get('event_ticker'); day=event_date(event,cfg['series']); ticker=m.get('ticker',''); local=datetime.fromtimestamp(now,cfg['tz'])
    close=timestamp(m.get('close_time')); opened=timestamp(m.get('open_time'))
    if day is None or not ticker.startswith(event+'-') or m.get('status') not in ('active','open') or m.get('market_type','binary')!='binary' or close is None or opened is None or not opened<=now<close:return None
    # Restrict to same/next day, before noon for same-day entries; avoid partial high forecasts.
    if day not in (local.date(),local.date()+timedelta(days=1)) or (day==local.date() and local.hour>=12):return None
    rules=str(m.get('rules_primary',''))+' '+str(m.get('rules_secondary',''))
    if not re.search(cfg['station'],rules,re.I) or not re.search(r'\b(highest|maximum|high temperature)\b',rules,re.I):return None
    if not re.search(r'National Weather Service|Weather Company|\bNWS\b',rules,re.I):return None
    band=bounds(m); f=forecasts.get(day.isoformat())
    if band is None or not f or not 0<=now-f['issued']<=MAX_FORECAST_AGE:return None
    lo,hi=band; mean=f['high']; sigma=3 if day==local.date() else 5
    p=prob(lo,hi,mean,sigma)
    stress=[prob(lo,hi,mean+shift,s) for shift in (-2,0,2) for s in (sigma,sigma+2)]
    label=(f'{hi}° or below' if lo is None else f'{lo}° or above' if hi is None else f'{lo}–{hi}°F')
    out={'ticker':ticker,'event':event,'date':day.isoformat(),'label':label,'close':close,'forecast_high':mean,'forecast_issued':f['issued'],'prob_yes':p,'prob_low':min(stress),'prob_high':max(stress),'sigma':sigma,'rules':rules[:2000],'sides':{}}
    for side,model,low in [('yes',p,min(stress)),('no',1-p,1-max(stress))]:
        bid=num(m.get(side+'_bid_dollars')); ask=num(m.get(side+'_ask_dollars')); size=num(m.get(side+'_ask_size_fp'))
        if bid is None or ask is None or not 0<=bid<=ask<1 or ask<=0:continue
        entry=round(ask+.01,4)
        if entry>=1:continue
        cost=entry+fee(entry); edge=model-cost; robust=low-cost
        # Ask size required for simulated one-contract fill, not a guaranteed actual fill.
        out['sides'][side]={'ask':ask,'bid':bid,'size':size,'entry':entry,'fee':fee(entry),'cost':cost,'edge':edge,'stress_edge':robust,'qualifies':bool(size is not None and size>=1 and ask-bid<=.06+1e-9 and robust>=.05 and close-now>=1800)}
    return out

class WeatherResearch:
    def __init__(self,city="NYC"):
        self.city=city;self.cfg=CITIES[city]
        self.lock=threading.Lock();self.data={'status':'Waiting for weather worker','at':0,'markets':[],'stats':{}};self.path=None
    def snapshot(self,now):
        with self.lock:out=dict(self.data)
        if not 0<=now-out.get('at',0)<=INTERVAL*2+60:
            out.update(status='Weather scan stale / waiting',markets=[])
        return out
    def publish(self,**kw):
        with self.lock:self.data=dict(kw)
    def connect(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        db=sqlite3.connect(self.path,timeout=5);db.row_factory=sqlite3.Row
        db.execute('PRAGMA journal_mode=WAL')
        db.executescript('''CREATE TABLE IF NOT EXISTS forecasts(ticker TEXT PRIMARY KEY,event TEXT, day TEXT, at REAL, closes REAL, probability REAL, midpoint REAL, detail TEXT, result TEXT);
        CREATE TABLE IF NOT EXISTS paper(event TEXT PRIMARY KEY,ticker TEXT,side TEXT,at REAL,closes REAL,cost REAL,edge REAL,detail TEXT,result TEXT,pnl REAL);''')
        return db
    def record(self,db,rows,now):
        with db:
            for r in rows:
                y=r['sides'].get('yes');mid=(y['ask']+y['bid'])/2 if y else None
                db.execute('INSERT OR IGNORE INTO forecasts VALUES(?,?,?,?,?,?,?,?,NULL)',(r['ticker'],r['event'],r['date'],now,r['close'],r['prob_yes'],mid,json.dumps(r,allow_nan=False)))
            # Single simulated entry per date/event across all exclusive brackets.
            choices={}
            for r in rows:
                for side,q in r['sides'].items():
                    if q['qualifies'] and (r['event'] not in choices or q['stress_edge']>choices[r['event']][2]['stress_edge']):choices[r['event']]=(r,side,q)
            for event,(r,side,q) in choices.items():
                db.execute('INSERT OR IGNORE INTO paper VALUES(?,?,?,?,?,?,?,?,NULL,NULL)',(event,r['ticker'],side,now,r['close'],q['cost'],q['stress_edge'],json.dumps(r,allow_nan=False)))
    def grade(self,db,ticker,result):
        if result not in ('yes','no'):return
        with db:
            db.execute('UPDATE forecasts SET result=? WHERE ticker=? AND result IS NULL',(result,ticker))
            db.execute('UPDATE paper SET result=?,pnl=ROUND(CASE WHEN side=? THEN 1-cost ELSE -cost END,4) WHERE ticker=? AND result IS NULL',(result,result,ticker))
    def stats(self,db):
        r=db.execute('SELECT COUNT(*) total,COUNT(result) settled,COALESCE(SUM(pnl>0),0) wins,COALESCE(SUM(pnl),0) pnl FROM paper').fetchone()
        b=db.execute("SELECT COUNT(*) forecasts,COUNT(result) graded,AVG(CASE WHEN result IS NOT NULL AND midpoint IS NOT NULL THEN (probability-(result='yes'))*(probability-(result='yes')) END) brier,AVG(CASE WHEN result IS NOT NULL AND midpoint IS NOT NULL THEN (midpoint-(result='yes'))*(midpoint-(result='yes')) END) market_brier FROM forecasts").fetchone()
        return dict(r)|dict(b)
    def export(self):
        if self.path is None or not self.path.exists():raise RuntimeError('Weather database not initialized')
        db=sqlite3.connect(self.path,timeout=3)
        try:
            buf=io.StringIO();w=csv.writer(buf);w.writerow(['record','ticker','event','side','timestamp','probability','cost','stress_edge','result','pnl','detail'])
            for r in db.execute('SELECT ticker,event,at,probability,result,detail FROM forecasts ORDER BY at'):w.writerow(['forecast',r[0],r[1],'',r[2],r[3],'','',r[4],'',r[5]])
            for r in db.execute('SELECT ticker,event,side,at,cost,edge,result,pnl,detail FROM paper ORDER BY at'):w.writerow(['paper',r[0],r[1],r[2],r[3],'',r[4],r[5],r[6],r[7],r[8]])
            return buf.getvalue().encode()
        finally:db.close()
    def run(self,get,path):
        db=None; forecasts={}; next_forecast=0; forecast_url=None; obs=None; next_obs=0
        while True:
            try:
                if db is None:db=self.connect(path)
                now=time.time()
                # Grade even when weather feeds fail; official finalized binary result only.
                pending=db.execute('SELECT ticker FROM forecasts WHERE result IS NULL AND closes<=? ORDER BY closes LIMIT 24',(now,)).fetchall()
                for r in pending:
                    try:
                        m=get('/markets/'+quote(r['ticker'],safe=''))['market']
                        if m.get('ticker')==r['ticker'] and m.get('status') in ('finalized','settled'):self.grade(db,r['ticker'],m.get('result'))
                    except Exception:continue
                now=time.time()
                if now>=next_forecast:
                    next_forecast=now+900
                    try:
                        if forecast_url is None:forecast_url=fetch_nws(self.cfg['point'])['properties']['forecast']
                        forecasts=parse_forecast(fetch_nws(forecast_url),time.time(),self.cfg['tz'])
                    except Exception:
                        forecasts={};forecast_url=None;next_forecast=now+INTERVAL
                if now>=next_obs:
                    next_obs=now+600
                    try:obs=parse_observation(fetch_nws(self.cfg['obs']),time.time())
                    except Exception:obs=None
                raw=get('/markets',{'series_ticker':self.cfg['series'],'status':'open','limit':100})
                if raw.get('cursor'):raise ValueError('Incomplete market listing')
                now=time.time();rows=[r for m in raw.get('markets',[]) if (r:=evaluate(m,forecasts,now,self.city)) is not None]
                self.record(db,rows,now)
                rows.sort(key=lambda r:(r['date'],r['ticker']))
                if obs and now-obs['at']>7200:obs=None
                self.publish(status='Collecting '+self.city+' weather research' if rows else 'Waiting: no supported fresh forecast / open contract',at=now,markets=rows,forecasts=forecasts,observation=obs,stats=self.stats(db))
            except Exception as exc:
                try:stats=self.stats(db) if db is not None else {}
                except Exception:stats={}
                self.publish(status='Weather worker unavailable: '+type(exc).__name__,at=time.time(),markets=[],stats=stats)
            time.sleep(INTERVAL)
