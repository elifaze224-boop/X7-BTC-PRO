"""Read-only, experimental scalp setup alerts. No order placement or probability claims."""
from datetime import datetime
from math import isfinite


def num(x):
    try:
        v=float(x)
        return v if isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


def signal(model, state, now):
    checks={k:bool((model.get('checks') or {}).get(k)) for k in ('sweep','shift','retest','trend','flow','quote')}
    m=state.get('market') or {}; q=state.get('quote') or {}; b=state.get('benchmark') or {}; ticker=m.get('ticker')
    result=dict(direction='WAIT',reason='Waiting for fresh market and benchmark',checks=checks,score=sum(checks.values()),ticker=ticker,at=now)
    def wait(reason):return dict(result,reason=reason)
    try: left=datetime.fromisoformat(m['close_time'].replace('Z','+00:00')).timestamp()-now
    except (KeyError, TypeError, ValueError, AttributeError):return result
    result['left']=left
    if not ticker or not ticker.startswith('KXBTC15M-') or not 0<left<=900 or state.get('market_error') or state.get('feed')!='Streaming BRTI' or not 0<=now-state.get('market_at',0)<=15 or not 0<=now-b.get('source_at',0)<=5 or not model.get('live'):return result
    if left<90:return wait('Less than 90 seconds left; scalp alert blocked')
    if not all(checks.values()) or not model.get('ready'):
        missing=[k for k,v in checks.items() if not v]
        return wait('Waiting for '+', '.join(missing) if missing else 'Waiting for confirmed setup')
    side=model.get('side');setup=model.get('setup') or {};t=num(setup.get('t'))
    if side not in ('yes','no') or setup.get('side')!=side or t is None or not 0<=now-t-10<20:return wait('Setup expired or missing')
    # A retest from before this market opened cannot trigger a new alert.
    if t<now+left-900:return wait('Waiting for setup in current contract')
    bid=num(q.get('yes_bid_dollars'));ask=num(q.get('yes_ask_dollars'))
    if q.get('ticker')!=ticker or not 0<=now-q.get('at',0)<=5 or bid is None or ask is None or not 0<bid<=ask<1 or ask-bid>.05+1e-9:return wait('Fresh narrow quote unavailable')
    offer=ask if side=='yes' else 1-bid
    if offer+.01>=1:return wait('Insufficient price room after assumed slippage')
    return dict(result,direction='UP' if side=='yes' else 'DOWN',side=side,reason='Six experimental scalp conditions aligned',setup=setup.get('kind'),setup_time=t,offer=offer,spread=ask-bid,signal_id=f'{ticker}:{side}:{int(t)}')
