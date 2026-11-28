"""Read-only multi-timeframe BRTI candles. No price interpolation or trade signals."""
import math
from brti_history import valid

FRAMES=(5,10,30,60,300)
KEEP=3*3600

class ScalpChart:
    def __init__(self):
        self.fast={}; self.cache={}; self.rev=0; self.last_prune=0

    @staticmethod
    def put(store,t,p):
        k=int(t//5); b=store.get(k)
        if b is None:
            store[k]=dict(o=p,h=p,l=p,c=p,first=t,last=t,seconds={int(t)})
        else:
            if t<b['first']:b.update(o=p,first=t)
            if t>=b['last']:b.update(c=p,last=t)
            b['h']=max(b['h'],p);b['l']=min(b['l'],p);b['seconds'].add(int(t))

    @staticmethod
    def valid_fast(k,b):
        return b['first']<=k*5+1 and b['last']>=k*5+3 and len(b['seconds'])>=4

    def live(self,t,p):
        self.put(self.fast,t,p)
        k=int(t//5)
        if k!=self.last_prune:
            self.last_prune=k
            for old in list(self.fast):
                if old<k-KEEP//5:del self.fast[old]

    def history(self,pairs,now):
        # History is only used if it supplies independently valid, completed 5s buckets.
        tmp={}
        for t,p in pairs:
            if now-KEEP<=t<int(now//5)*5:self.put(tmp,t,p)
        changed=False
        for k,b in tmp.items():
            if self.valid_fast(k,b) and (k not in self.fast or not self.valid_fast(k,self.fast[k])):
                self.fast[k]=b;changed=True
        if changed:self.rev+=1;self.cache.clear()

    def aggregate(self,start,step,minute_bars,partial=False,now=None):
        unit=5 if step<60 else 60; source=self.fast if unit==5 else minute_bars
        check=self.valid_fast if unit==5 else valid
        end=start+step if not partial else min(start+step,(int(now//unit)+1)*unit)
        rows=[]; incomplete=False
        for t in range(start,end,unit):
            k=t//unit;b=source.get(k)
            current=partial and t==int(now//unit)*unit
            if b is None:
                if not partial:return None
                incomplete=True;continue
            if not current and not check(k,b):
                if not partial:return None
                incomplete=True;continue
            rows.append(b)
        if not rows:return None
        return dict(t=start,o=rows[0]['o'],h=max(b['h'] for b in rows),l=min(b['l'] for b in rows),c=rows[-1]['c'],**({'partial':True,'started_late':incomplete or rows[0]['first']>start+(1 if unit==5 else 3)} if partial else {}))

    def series(self,step,now,minute_bars):
        end=int(now//step)*step; key=(end,self.rev)
        old=self.cache.get(step)
        if old and old[0]==key:return old[1]
        out=[];segment=[]
        for start in range(end-300*step,end,step):
            b=self.aggregate(start,step,minute_bars)
            if b is None:segment=[];continue
            segment.append(b);segment=segment[-180:]
            if start<end-120*step:continue
            c=[x['c'] for x in segment]
            for n in (9,21):
                if len(c)>=n:
                    v=sum(c[:n])/n
                    for p in c[n:]:v+=(p-v)*2/(n+1)
                    b['e'+str(n)]=v
            if len(c)>=15:
                d=[y-x for x,y in zip(c,c[1:])];g=sum(max(x,0) for x in d[:14])/14;l=sum(max(-x,0) for x in d[:14])/14
                for x in d[14:]:g=(g*13+max(x,0))/14;l=(l*13+max(-x,0))/14
                b['rsi']=50 if g==l==0 else 100 if l==0 else 100-100/(1+g/l)
            if len(segment)>=13:
                hi=max(x['h'] for x in segment[-13:-1]);lo=min(x['l'] for x in segment[-13:-1]);b.update(res=hi,sup=lo)
                sl=b['l']<lo and b['c']>lo;sh=b['h']>hi and b['c']<hi
                b['event']='Bullish break' if b['c']>hi else 'Bearish break' if b['c']<lo else 'Both swept' if sl and sh else 'Low swept' if sl else 'High swept' if sh else None
            out.append(b)
        self.cache[step]=(key,out);return out

    def snapshot(self,now,minute_bars,live):
        frames={}; alignment={}
        for step in FRAMES:
            rows=self.series(step,now,minute_bars);start=int(now//step)*step
            current=self.aggregate(start,step,minute_bars,True,now) if live else None
            frames[str(step)]={'rows':rows,'current':current}
            if step in (10,60,300):
                b=rows[-1] if rows and rows[-1]['t']==start-step else {}
                if not live or not all(k in b for k in ('e9','e21','rsi')):bias='Warming / stale'
                elif b['e9']>b['e21'] and b['rsi']>50:bias='Bullish'
                elif b['e9']<b['e21'] and b['rsi']<50:bias='Bearish'
                else:bias='Mixed'
                alignment[str(step)]={'bias':bias,'rsi':b.get('rsi') if live else None}
        return frames,alignment
