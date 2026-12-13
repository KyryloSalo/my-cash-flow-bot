"""Synthetic cold/warm Investments state acceptance; no DB or provider network. Run with python -I -B."""
import sys,json,time,socket,importlib
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from types import SimpleNamespace
from contextlib import ExitStack
from unittest.mock import patch
from pathlib import Path
ROOT=str(Path(__file__).resolve().parents[1])
sys.path.insert(0,ROOT+'/admin_service')
from django.conf import settings
from django.apps import AppConfig
settings.configure(SECRET_KEY='synthetic-only',USE_TZ=True,TIME_ZONE='UTC',INSTALLED_APPS=['django.contrib.auth','django.contrib.contenttypes','investments',AppConfig('miniapp',importlib.import_module('miniapp')),'users'],DATABASES={'default':{'ENGINE':'django.db.backends.dummy'}},CACHES={'default':{'BACKEND':'django.core.cache.backends.locmem.LocMemCache'}},INVESTMENTS_MARKET_PREVIEW=True)
import django
django.setup()
from investments import services,portfolio_history as ph,asset_history as ah,portfolio_usd as pu,state_cache as sc
from investments.engine import replay
from investments.money import wire
from miniapp.yahoo_quotes import Quote
from django.core.cache import cache
TODAY=date(2026,12,13); NOW=datetime(2026,12,13,12,tzinfo=timezone.utc);START=TODAY-timedelta(days=730)
events=[{'id':f'e{i}','account_id':'a','instrument_id':f'i{i%10}','kind':'buy','currency':'USD','quantity':'1','price':'100','sequence':1,'trade_date':(START+timedelta(days=i+1)).isoformat()} for i in range(400)]
accounts=[{'id':'a','cash_mode':'complete','opening_cash':[{'date':START.isoformat(),'currency':'USD','amount':'100000'}]}]
opening={'id':'opening','account_id':'a','kind':'opening_cash','sequence':0,'currency':'USD','amount':'100000','trade_date':START.isoformat()}
t=time.perf_counter();ledger=wire(replay([opening]+events,{},cash_modes={'a':'complete'}));print('fixture_replay_seconds',time.perf_counter()-t)
projection={'revision':1,'accounts':accounts,'instruments':[{'id':f'i{i}','asset_type':'stock','listings':[{'exchange':'yahoo','ticker':f'SYN{i}','currency':'USD'}]} for i in range(10)],'events':events,'replay':ledger,'cash':ledger['cash'],'positions':ledger['positions'],'valuations':[{**p,'price':None,'market_value':None} for p in ledger['positions']],'rates':{},'warnings':[]}
assert len(projection['positions'])==10 and len(events)==400
bars={(START+timedelta(days=i)).isoformat():{'price':'110','currency':'USD','as_of':(START+timedelta(days=i)).isoformat()+'T16:00:00+00:00','source':'synthetic_daily_close'} for i in range(731)}
intraday={'status':'available','currency':'USD','stale':False,'points':[{'time':(NOW-timedelta(minutes=5*i)).isoformat(),'as_of':(NOW-timedelta(minutes=5*i)).isoformat(),'price':'110'} for i in range(288,0,-1)]}
metrics={};calls={};delay=0.;seen=set()
def timed(name,fn):
 def call(*a,**k):
  t=time.perf_counter()
  try:return fn(*a,**k)
  finally:metrics[name]=metrics.get(name,0)+time.perf_counter()-t;calls[name]=calls.get(name,0)+1
 return call
def quote(symbol,**kw):
 if symbol not in seen:time.sleep(delay);seen.add(symbol)
 return Quote(symbol,Decimal('110'),'USD',NOW)
def hist(p,**kw):return original_hist(p,history_loader=lambda *a:bars,**kw)
def asset(p,**kw):return original_asset(p,history_loader=lambda *a:bars,**kw)
def intra(p,**kw):return original_intra(p,now=NOW,history_loader=lambda *a,**k:intraday)
original_hist=ph.historical_portfolio;original_asset=ah.asset_price_histories;original_intra=ph.intraday_portfolio
clock=[0.]; warm=sc.WarmStateCache(clock=lambda:clock[0]);scope=SimpleNamespace(pk=1,revision=1)
request=SimpleNamespace(session=SimpleNamespace(session_key='synthetic-session'));actor=SimpleNamespace(pk=1,created_at=NOW)
with ExitStack() as stack:
 stack.enter_context(patch.object(socket.socket,'connect',side_effect=AssertionError('network forbidden')))
 stack.enter_context(patch.object(services,'_scope',return_value=scope));stack.enter_context(patch.object(services,'_assert_access',return_value=None))
 stack.enter_context(patch.object(services,'_state',return_value=projection));stack.enter_context(patch('investments.snapshots.cached_projection',side_effect=lambda s,u,f,b:b()))
 stack.enter_context(patch('investments.import_undo.summaries',return_value=[]))
 stack.enter_context(patch.object(services.timezone,'localdate',return_value=TODAY))
 stack.enter_context(patch('miniapp.yahoo_quotes.get_cached_quote',side_effect=timed('quote_provider_seam',quote)))
 stack.enter_context(patch.object(ph,'replay',side_effect=timed('historical_replay_cpu',ph.replay)))
 stack.enter_context(patch.object(ph,'historical_portfolio',side_effect=timed('historical_portfolio',hist)))
 stack.enter_context(patch.object(ph,'intraday_portfolio',side_effect=timed('intraday_portfolio',intra)))
 stack.enter_context(patch.object(ah,'asset_price_histories',side_effect=timed('asset_price_histories',asset)))
 stack.enter_context(patch.object(pu,'usd_overlay',side_effect=timed('usd_overlay',pu.usd_overlay)))
 stack.enter_context(patch.object(services,'market_valuations',side_effect=timed('market_valuations',services.market_valuations)))
 stack.enter_context(patch.object(services,'state',side_effect=timed('services.state_mock_db',services.state)))
 stack.enter_context(patch.object(sc,'warm_cache',warm))
 for scenario,latency in [('zero_network',0.),('injected_200ms_cold_quote',.2)]:
  delay=latency;seen.clear();cache.clear();warm.entries.clear()
  for label,at in [('cold',0.),('warm_within30',1.),('warm_after30',31.)]:
   clock[0]=at;metrics.clear();calls.clear();cpu=time.process_time();t=time.perf_counter();result=sc.warm_state(request,actor,None,state_service=services);elapsed=time.perf_counter()-t;cpu=time.process_time()-cpu
   t=time.perf_counter();encoded=json.dumps(result,separators=(',',':'));serialization=time.perf_counter()-t
   assert len(result['portfolio_history']['points'])==731 and len(result['asset_price_histories'])==10 and result['portfolio_intraday']['status']=='available'
   print(json.dumps({'scenario':scenario,'phase':label,'elapsed_s':elapsed,'process_cpu_s':cpu,'stages_s':metrics,'calls':calls,'serialization_s':serialization,'bytes':len(encoded.encode()),'warm_entries':len(warm.entries),'history_points':731,'intraday_points':len(result['portfolio_intraday']['points'])}))
   if scenario=='zero_network' and label=='cold': zero_cold_elapsed=elapsed
   if label == 'warm_within30':
    assert calls.get('quote_provider_seam',0)==0, 'Fresh warm state must not revisit quote cache'
   if label != 'cold':
    assert calls.get('historical_portfolio',0)==0, 'Warm reopen must reuse dated history'
   if scenario=='injected_200ms_cold_quote' and label=='cold':
    print('injected_quote_delay_seconds', latency * len(seen))
assert zero_cold_elapsed <= 1.0, f'Cold synthetic state exceeded 1s without network: {zero_cold_elapsed:.3f}s'