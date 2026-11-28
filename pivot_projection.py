# SPDX-License-Identifier: MPL-2.0
# Inspired by Next Pivot Projection [Trendoscope], © HeWhoMustNotBeNamed.
# Independent Python adaptation; not a port of the imported Pine libraries.
from collections import defaultdict
from statistics import median

DEPTH = 3
MIN_MATCH = 15
HISTORY = 2880

def valid(k,b):
    return b['first']<=k*60+3 and b['last']>=k*60+56 and b['count']>=45

def quantile(values,q):
    a=sorted(values); x=(len(a)-1)*q; i=int(x)
    return a[i]+(a[min(i+1,len(a)-1)]-a[i])*(x-i)

def swings(segment,depth=DEPTH):
    # Only recognize a pivot after depth completed bars to its right. Never revise an accepted pivot.
    if len(segment)<2*depth+1:return []
    piv=[]; closes=[b['c'] for _,b in segment]; rsi=[None]*len(closes); e9=e21=closes[0]; es=[]; g=l=0
    for i,c in enumerate(closes):
        if i:
            d=c-closes[i-1]; up=max(d,0); dn=max(-d,0)
            if i<=14:g+=up/14;l+=dn/14
            else:g=(13*g+up)/14;l=(13*l+dn)/14
            if i>=14:rsi[i]=50 if g==l==0 else 100 if l==0 else 100-100/(1+g/l)
        e9+=(c-e9)*.2;e21+=(c-e21)/11;es.append(1 if e9>=e21 else -1)
    for i in range(depth,len(segment)-depth):
        k,b=segment[i]; neighbors=[x for _,x in segment[i-depth:i]+segment[i+1:i+depth+1]]
        high=all(b['h']>x['h'] for x in neighbors); low=all(b['l']<x['l'] for x in neighbors)
        if high==low:continue # ambiguous double pivot or no pivot
        side=1 if high else -1
        if piv and piv[-1]['side']==side:continue # immutable alternating pivots; deliberate difference from zigzag
        price=b['h'] if high else b['l']; prev=next((p for p in reversed(piv) if p['side']==side),None)
        state=None
        if prev and rsi[i] is not None and prev['rsi'] is not None and i>=21:
            state=(es[i],int(side*(price-prev['price'])>0),int(side*(rsi[i]-prev['rsi'])>0))
        piv.append({'minute':k,'confirmed':segment[i+depth][0]+1,'side':side,'price':price,'rsi':rsi[i],'state':state})
    return piv

def projection(bars,now):
    last=int(now//60)-1; segments=[]; seg=[]
    for k in sorted(bars):
        if k>last or k<last-HISTORY+1:continue
        b=bars[k]
        if not valid(k,b):
            if seg:segments.append(seg);seg=[]
            continue
        if seg and k!=seg[-1][0]+1:segments.append(seg);seg=[]
        seg.append((k,b))
    if seg:segments.append(seg)
    exact=defaultdict(list); broad=defaultdict(list); allside=defaultdict(list); current=[]; recent=0
    for segment in segments:
        p=swings(segment)
        if segment[-1][0]==last:current=p;recent=len(segment)
        for i in range(2,len(p)):
            a,b,c=p[i-2:i+1]; base=abs(b['price']-a['price']); move=c['side']*(c['price']-b['price'])
            if base<=0 or move<=0:continue
            row=(move/base,c['minute']-b['minute'],int(c['side']*(c['price']-a['price'])>0))
            allside[c['side']].append(row)
            if b['state'] is not None:broad[(c['side'],b['state'])].append(row)
            if a['state'] is not None and b['state'] is not None:exact[(c['side'],a['state'],b['state'])].append(row)
    out={'ready':False,'reason':'Collecting completed BRTI candles','bars':recent,'pivots':len(current),'min_sample':MIN_MATCH,'depth':DEPTH,'history_bars':sum(map(len,segments))}
    if len(current)<2:return out
    a,b=current[-2:];side=-b['side'];base=abs(b['price']-a['price']);out.update(anchor=b['price'],anchor_time=b['minute']*60,confirmed_at=b['confirmed']*60,next_side='High' if side==1 else 'Low')
    if base<=0:return out
    matches=exact.get((side,a['state'],b['state']),[]) if a['state'] is not None and b['state'] is not None else []
    group='Two-pivot pattern'
    if len(matches)<MIN_MATCH:matches=broad.get((side,b['state']),[]) if b['state'] is not None else [];group='One-pivot pattern'
    if len(matches)<MIN_MATCH:matches=allside[side];group='All same-side swings'
    out.update(sample=len(matches),match=group)
    if len(matches)<MIN_MATCH:out['reason']='Not enough completed reference swings';return out
    ratios=[x[0] for x in matches]; durations=[x[1] for x in matches]
    price=lambda ratio:b['price']+side*base*ratio
    band=sorted([price(quantile(ratios,.25)),price(quantile(ratios,.75))]); typical=median(durations); elapsed=now/60-b['minute']; counts=sum(x[2] for x in matches)
    scenarios={}
    for flag,label in [(1,'HH' if side==1 else 'LL'),(0,'LH' if side==1 else 'HL')]:
        subset=[x for x in matches if x[2]==flag]
        scenarios[label]={'count':len(subset),'frequency':len(subset)/len(matches),'target':price(median([x[0] for x in subset])) if len(subset)>=5 else None}
    out.update(ready=True,reason='Historical swing projection',target=price(median(ratios)),band_low=band[0],band_high=band[1],median_bars=typical,elapsed=elapsed,remaining_bars=max(0,typical-elapsed),overdue=elapsed>=typical,scenarios=scenarios,ratio=median(ratios))
    return out
