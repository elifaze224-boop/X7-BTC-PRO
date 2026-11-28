"""Experimental 30s B/S + RSI + live trade pressure + 1m pivot. Read-only."""
from ema_strategy import num


def evaluate(base, rows, state, pivot, now):
    last=rows[-1] if rows else {}
    b=state.get('benchmark') or {}; m=state.get('market') or {}
    live=(state.get('feed')=='Streaming BRTI' and 0<=now-b.get('source_at',0)<=5)
    latest=live and last.get('t')==int(now//30)*30-30
    rsi=num(last.get('rsi')) if latest else None
    side=base.get('side') if base.get('direction') in ('UP','DOWN') else None
    mark=last.get('ema_signal') if latest else None
    k=state.get('trade_flow') or {}; t=k.get('trades') or {}
    c=state.get('spot_flow') or {}; d=c.get('data') or {}
    active=bool(m.get('ticker') and not state.get('market_error') and 0<=now-state.get('market_at',0)<=15 and (base.get('left') or 0)>0)
    kp=num(t.get('yes_pct')) if active and k.get('ticker')==m.get('ticker') and t.get('complete') and 0<=now-k.get('at',0)<=3 and 0<=now-t.get('window_end',0)<=3 and (t.get('unknown') or 0)==0 and (t.get('yes') or 0)+(t.get('no') or 0)>0 else None
    cp=num(d.get('buy_pct')) if 0<=now-c.get('at',0)<=3 and 0<=now-d.get('at',0)<=3 and (d.get('buy') or 0)+(d.get('sell') or 0)>0 else None
    p=pivot or {}; target=num(p.get('target')) if live and p.get('ready') else None
    price=num(b.get('price')) if live else None
    pd='yes' if target is not None and price is not None and target>price and p.get('next_side')=='High' else 'no' if target is not None and price is not None and target<price and p.get('next_side')=='Low' else None
    direction=side or ('yes' if mark=='up' else 'no' if mark=='down' else None)
    def aligned(v):return bool(direction and v is not None and (v>50 if direction=='yes' else v<50))
    checks=dict(signal=bool(side),rsi=aligned(rsi),coinbase=aligned(cp),kalshi=aligned(kp),pivot=bool(direction and pd==direction))
    details=dict(checks=checks,score=sum(checks.values()),candidate=direction, rsi=rsi,coinbase=cp,kalshi=kp,pivot_target=target,pivot_side=pd,pivot_overdue=bool(p.get('overdue')),mark=mark)
    def variant(name, keys):
        result=dict(base,confluence=details)
        if side and all(checks[x] for x in keys):
            result.update(signal_id=name+':'+base['signal_id'],setup=name,reason='30s signal + '+('both live flows' if name=='flow30' else 'all five confirmations'))
        else:
            result.update(direction='WAIT',side=None,signal_id=None,reason=base.get('reason') if not side else 'Waiting for '+', '.join(x for x in keys if not checks[x]))
        return result
    return variant('flow30',('signal','coinbase','kalshi')),variant('confluence30',tuple(checks)),details


def prepared(rows,state,pivot,now,memory):
    """V15 trial: retain a closed 30s marker for its entire following bar.
    No orders, no preparation from an unfinished bar, no alert on stale data.
    """
    from ema_strategy import signal
    base=signal(rows,state,now,30,max_age=30)
    last=rows[-1] if rows else {}
    marker=last.get('ema_signal')
    ticker=(state.get('market') or {}).get('ticker')
    end=int(now//30)*30
    identity=(ticker,last.get('t'),marker)
    if memory.get('id')!=identity:
        memory.clear();memory.update(id=identity,invalid=False)
    # Once a reference stop/target is observed, do not resurrect the setup.
    b=state.get('benchmark') or {}; price=num(b.get('price'))
    low=num(last.get('btc_stop')); high=num(last.get('btc_target'))
    live=state.get('feed')=='Streaming BRTI' and 0<=now-b.get('source_at',0)<=5
    if marker and live and price is not None and low is not None and high is not None and not min(low,high)<price<max(low,high):
        memory['invalid']=True
    _,full,details=evaluate(base,rows,state,pivot,now)
    full=dict(full,confluence=details)
    if memory.get('invalid'):
        return dict(full,direction='WAIT',side=None,signal_id=None,reason='Setup canceled: BTC reference stop or target reached'),details
    if base.get('direction') not in ('UP','DOWN'):
        return full,details
    left=max(0,end+30-now)
    if full.get('direction') in ('UP','DOWN'):
        full.update(signal_id='prepare30:'+base['signal_id'],setup='V15 five-confirmation',reason='All five confirmations aligned')
    else:
        full.update(direction='PREPARE_BUY' if base['side']=='yes' else 'PREPARE_SELL',side=None,signal_id=None,prepare_id='prep:'+base['signal_id'],reason='Waiting for '+', '.join(k for k,v in details['checks'].items() if not v))
    full['confirm_left']=left
    return full,details
