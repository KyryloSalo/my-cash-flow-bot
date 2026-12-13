import unittest
from datetime import datetime, timedelta, timezone
from investments.portfolio_history import intraday_portfolio

NOW = datetime(2026, 12, 13, 12, tzinfo=timezone.utc)

def projection():
    return {'accounts': [{'id': 'a', 'cash_mode': 'complete'}, {'id': 'b', 'cash_mode': 'complete'}],
            'cash': {'a': {'USD': '100'}, 'b': {'USD': '50'}}, 'events': [],
            'positions': [{'account_id': 'a', 'instrument_id': 'eth', 'currency': 'USD', 'quantity': '2'},
                          {'account_id': 'b', 'instrument_id': 'spy', 'currency': 'USD', 'quantity': '3'}],
            'instruments': [{'id': 'eth', 'listings': [{'exchange': 'yahoo', 'ticker': 'ETH-USD', 'currency': 'USD'}]},
                            {'id': 'spy', 'listings': [{'exchange': 'yahoo', 'ticker': 'SPY', 'currency': 'USD'}]}]}

def bars(provider, symbol, **kwargs):
    start = NOW - timedelta(days=1)
    points = [{'time': (start + timedelta(minutes=5*i)).isoformat(),
               'as_of': (start + timedelta(minutes=5*i)).isoformat(), 'price': str(10+i), 'source': 'yahoo_5m_close'}
              for i in range(288)]
    if symbol == 'SPY':
        stamp = '2026-12-11T21:00:00+00:00'
        points = [{'time': stamp, 'as_of': stamp, 'price': '20', 'source': 'yahoo_5m_close'}]
    return {'currency': 'USD', 'status': 'available', 'stale': False, 'points': points,
            'closed_weekend': symbol == 'SPY'}

class PortfolioValuationTests(unittest.TestCase):
    def test_unavailable_day_has_no_fake_moving_window_metadata(self):
        p = projection(); p['cash']['a']['USDT'] = '1'
        first = intraday_portfolio(p, now=NOW)
        second = intraday_portfolio(p, now=NOW + timedelta(seconds=1))
        self.assertEqual(first, second)
        self.assertIsNone(first['start'])
        self.assertIsNone(first['end'])

    def test_monday_full_session_is_real_1d_without_24h_continuity(self):
        now = datetime(2026, 12, 14, 21, 6, tzinfo=timezone.utc)
        p = projection()
        p['positions'] = p['positions'][1:]
        opened = now.replace(hour=14, minute=30)
        quotes = [{'time': (opened + timedelta(minutes=5*i)).isoformat(),
                   'as_of': (opened + timedelta(minutes=5*i)).isoformat(),
                   'price': str(100+i), 'source': 'yahoo_5m_close'} for i in range(1,79)]
        result = intraday_portfolio(p, now=now, history_loader=lambda *a, **k: {
            'currency': 'USD', 'status': 'available', 'points': quotes})
        self.assertEqual(result['status'], 'available')
        self.assertEqual(len(result['points']), 78)
        self.assertEqual(result['points'][0]['time'], quotes[0]['time'])
        self.assertEqual(result['points'][-1]['time'], quotes[-1]['time'])
        self.assertNotIn('positions', result['points'][0]['account_valuations'][1])
        self.assertEqual(result['position_baselines']['b|spy|USD'], {
            'baseline_market_value_usd': '303', 'first_quote_as_of': quotes[0]['time'],
            'last_quote_as_of': quotes[-1]['time'], 'status': 'moving'})

    def test_recent_fee_fx_opening_unknown_date_and_cash_fail_closed(self):
        cases = []
        p=projection(); p['accounts'][0]['cash_mode']='incomplete'; cases.append(p)
        p=projection(); p['cash']['a']['USDT']='1'; cases.append(p)
        p=projection(); p['events']=[{'trade_date':'2026-12-01','fees':[{'paid_date':'2026-12-13','currency':'USD'}]}]; cases.append(p)
        p=projection(); p['events']=[{'trade_date':'2026-12-01','fees':[{'paid_date':'2026-12-01','currency':'EUR'}]}]; cases.append(p)
        p=projection(); p['accounts'][0]['opening_cash']=[{'currency':'USD','amount':'100'}]; cases.append(p)
        p=projection(); p['events']=[{'currency':'USD'}]; cases.append(p)
        for p in cases:
            with self.subTest(projection=p):
                def forbidden(*args, **kwargs):
                    self.fail('unsafe account must not trigger market IO')
                result=intraday_portfolio(p,now=NOW,history_loader=forbidden)
                self.assertEqual(result['status'],'unavailable')
                self.assertEqual(result['points'],[])

    def test_stale_provider_error_wrong_unit_and_oversize_never_return_partial(self):
        for mutation in ['stale','error','unit','oversize','missing','duplicate','nan']:
            with self.subTest(mutation=mutation):
                def loader(provider,symbol,**kwargs):
                    if mutation=='error':
                        raise ValueError('provider unavailable')
                    data=bars(provider,symbol,**kwargs)
                    if symbol=='ETH-USD':
                        if mutation=='stale': data['stale']=True
                        if mutation=='unit': data['currency']='USDT'
                        if mutation=='oversize': data['points']*=2
                        if mutation=='missing': data['points']=[]
                        if mutation=='duplicate': data['points'][1]=data['points'][0]
                        if mutation=='nan': data['points'][0]['price']='NaN'
                    return data
                result=intraday_portfolio(projection(),now=NOW,history_loader=loader)
                self.assertEqual(result['status'],'unavailable')
                self.assertEqual(result['points'],[])


    def test_moving_crypto_closed_stock_cash_and_filterable_accounts(self):
        result = intraday_portfolio(projection(), now=NOW, history_loader=bars)
        self.assertEqual(result['status'], 'available')
        self.assertEqual(len(result['points']), 288)
        first, last = result['points'][0], result['points'][-1]
        self.assertEqual([r['market_value_usd'] for r in first['account_valuations']], ['120', '110'])
        self.assertEqual([r['market_value_usd'] for r in last['account_valuations']], ['694', '110'])
        baseline = result['position_baselines']['b|spy|USD']
        self.assertEqual(baseline['last_quote_as_of'], '2026-12-11T21:00:00+00:00')
        self.assertEqual(baseline['status'], 'carried_market_closed')
        self.assertFalse(result['interpolated'])

    def test_missing_real_bar_marks_break_without_inventing_a_price_or_timestamp(self):
        def loader(provider, symbol, **kwargs):
            data = bars(provider, symbol, **kwargs)
            if symbol == 'ETH-USD':
                del data['points'][15]
            return data
        result = intraday_portfolio(projection(), now=NOW, history_loader=loader)
        self.assertEqual(result['status'], 'available')
        self.assertEqual(len(result['points']), 287)
        missing = (NOW - timedelta(days=1) + timedelta(minutes=75)).isoformat()
        self.assertNotIn(missing, [p['time'] for p in result['points']])
        self.assertTrue(result['points'][15]['gap_before'])
        self.assertEqual(sum(bool(p.get('gap_before')) for p in result['points']), 1)

    def test_us_sunday_closure_remains_valid_after_utc_monday(self):
        now = datetime(2026,12,14,1,tzinfo=timezone.utc)
        end = datetime(2026,12,11,21,tzinfo=timezone.utc)
        def loader(provider,symbol,**kwargs):
            stamps = [now-timedelta(minutes=5*i) for i in range(288,0,-1)] if symbol == 'ETH-USD' else [end]
            data = {'currency':'USD','status':'available','points':[
                {'time':s.isoformat(),'as_of':s.isoformat(),'price':'20'} for s in stamps]}
            if symbol == 'SPY':
                data.update(closed_weekend=True,closed_intervals=[{'start':end.isoformat(),
                    'end':'2026-12-14T14:30:00+00:00','quote_as_of':end.isoformat()}])
            return data
        result = intraday_portfolio(projection(),now=now,history_loader=loader)
        self.assertEqual(result['status'],'available')
        self.assertEqual(result['points'][-1]['account_valuations'][1]['market_value_usd'],'110')
        self.assertEqual(result['position_baselines']['b|spy|USD']['last_quote_as_of'],end.isoformat())

    def test_weekend_equity_only_has_no_fabricated_movement(self):
        p = projection(); p['positions'] = p['positions'][1:]
        result = intraday_portfolio(p, now=NOW, history_loader=bars)
        self.assertEqual(result['points'], [])
        self.assertEqual(result['reason'], 'no_moving_intraday_market')

    def test_wednesday_thursday_sessions_keep_real_samples_and_explicit_overnight_break(self):
        now = datetime(2026, 12, 10, 16, tzinfo=timezone.utc)
        p = projection(); p['positions'] = p['positions'][1:]
        stamps = [datetime(2026,12,9,20,55,tzinfo=timezone.utc),
                  datetime(2026,12,9,21,tzinfo=timezone.utc),
                  datetime(2026,12,10,14,35,tzinfo=timezone.utc),
                  datetime(2026,12,10,14,40,tzinfo=timezone.utc)]
        result = intraday_portfolio(p, now=now, history_loader=lambda *a, **k: {
            'currency':'USD','status':'available','points':[
                {'time':s.isoformat(),'as_of':s.isoformat(),'price':'20'} for s in stamps]})
        self.assertEqual([r['time'] for r in result['points']], [s.isoformat() for s in stamps])
        self.assertEqual([bool(r.get('gap_before')) for r in result['points']], [False,False,True,False])

    def test_mixed_weekday_overnight_carries_only_verified_closed_stock(self):
        now = datetime(2026,12,10,12,tzinfo=timezone.utc)
        end = datetime(2026,12,9,21,tzinfo=timezone.utc)
        crypto = [now-timedelta(minutes=5*i) for i in range(288,0,-1)]
        for verified in (False, True):
            def loader(provider,symbol,**kwargs):
                stamps = crypto if symbol == 'ETH-USD' else [end]
                data = {'currency':'USD','status':'available','points':[
                    {'time':s.isoformat(),'as_of':s.isoformat(),'price':'20'} for s in stamps]}
                if verified and symbol == 'SPY':
                    data['closed_intervals'] = [{'start':end.isoformat(),
                        'end':'2026-12-10T14:30:00+00:00','quote_as_of':end.isoformat()}]
                return data
            result = intraday_portfolio(projection(), now=now, history_loader=loader)
            self.assertEqual(result['status'], 'available')
            self.assertEqual(result['points'][-1]['account_valuations'][1]['market_value_usd'], '110' if verified else None)
            self.assertEqual(result['points'][-1]['account_valuations'][0]['market_value_usd'], '140')
            baseline = result['position_baselines']['b|spy|USD']
            self.assertIsNone(baseline['baseline_market_value_usd']) # unknown at rolling-window start
            self.assertEqual(baseline['last_quote_as_of'], end.isoformat() if verified else None)
            # Missing stock during the session is never forward-filled, even
            # with a verified overnight closure later in the same window.
            self.assertIsNone(result['points'][0]['account_valuations'][1]['market_value_usd'])

    @staticmethod
    def large_projection(count, symbols=1, accounts=2):
        p = projection()
        p['accounts'] = [{'id':str(a),'cash_mode':'complete'} for a in range(accounts)]
        p['cash'] = {str(a): {'USD':'100'} for a in range(accounts)}
        p['positions'] = [{'account_id':str(i%accounts),'instrument_id':str(i),'currency':'USD','quantity':'2'}
                          for i in range(count)]
        p['instruments'] = [{'id':str(i),'listings':[{'exchange':'yahoo','ticker':'ETH-USD' if symbols==1 else 'SYM'+str(i%symbols),'currency':'USD'}]}
                            for i in range(count)]
        return p

    def test_100_positions_compact_and_1000_rejected_before_provider_io(self):
        import json, time, tracemalloc
        calls = []
        def loader(provider,symbol,**kwargs):
            calls.append(symbol)
            return bars(provider,'ETH-USD',**kwargs)
        tracemalloc.start()
        started = time.perf_counter()
        result = intraday_portfolio(self.large_projection(100), now=NOW, history_loader=loader)
        elapsed = time.perf_counter()-started
        _, peak = tracemalloc.get_traced_memory(); tracemalloc.stop()
        size = len(json.dumps(result).encode())
        self.assertEqual(result['status'], 'available')
        self.assertEqual(len(result['position_baselines']), 100)
        self.assertEqual(calls, ['ETH-USD'])
        self.assertLess(size, 150000)
        # A cold process allocates its thread-pool/import machinery once; the
        # steady-state request must remain much smaller than that bootstrap.
        self.assertLess(peak, 12*1024*1024)
        self.assertLess(elapsed, 2)
        tracemalloc.start()
        intraday_portfolio(self.large_projection(100), now=NOW, history_loader=loader)
        _, warm_peak = tracemalloc.get_traced_memory(); tracemalloc.stop()
        self.assertLess(warm_peak, 4*1024*1024)
        print(f'PERF 100 positions: {elapsed:.4f}s, {size} bytes, cold peak {peak} bytes, warm peak {warm_peak} bytes')
        calls.clear(); started = time.perf_counter()
        result = intraday_portfolio(self.large_projection(1000), now=NOW, history_loader=loader)
        elapsed = time.perf_counter()-started
        self.assertEqual(result['reason'], 'intraday_resource_limit')
        self.assertEqual(calls, [])
        self.assertLess(elapsed, .5)
        print(f'PERF 1000 positions: rejected in {elapsed:.4f}s, zero provider calls')


    def test_max_supported_shape_stays_below_four_mib(self):
        import json
        p = self.large_projection(256,symbols=16,accounts=32)
        # Long IDs exercise the account-row payload, not only a tiny fixture.
        rename = {a['id']: a['id']+'x'*120 for a in p['accounts']}
        for a in p['accounts']: a['id'] = rename[a['id']]
        p['cash'] = {rename[k]:v for k,v in p['cash'].items()}
        for position in p['positions']: position['account_id'] = rename[position['account_id']]
        calls=[]
        def loader(provider,symbol,**kwargs):
            calls.append(symbol)
            return bars(provider,'ETH-USD',**kwargs)
        result = intraday_portfolio(p,now=NOW,history_loader=loader)
        self.assertEqual(result['status'],'available')
        self.assertEqual(len(calls),16)
        self.assertEqual(len(result['position_baselines']),256)
        self.assertEqual(len(result['points']),288)
        size=len(json.dumps(result).encode())
        self.assertLess(size,4*1024*1024)
        print(f'PERF max supported 256 positions/32 accounts/16 symbols: {size} bytes')

    def test_cold_distinct_market_sources_have_bounded_parallel_fetch(self):
        import threading
        import time
        p = self.large_projection(8, symbols=8, accounts=2)
        guard = threading.Lock()
        active = [0]
        peak = [0]
        def loader(provider, symbol, **kwargs):
            with guard:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
            try:
                time.sleep(.06)
                return bars(provider, 'ETH-USD', **kwargs)
            finally:
                with guard:
                    active[0] -= 1
        result = intraday_portfolio(p, now=NOW, history_loader=loader)
        self.assertEqual(result['status'], 'available')
        self.assertGreaterEqual(peak[0], 2, 'cold symbols are still fetched serially')
        self.assertLessEqual(peak[0], 4, 'provider concurrency must stay bounded')

    def test_position_symbol_account_and_decimal_limits_precede_provider_io(self):
        for p in [self.large_projection(257), self.large_projection(20,symbols=17),
                  self.large_projection(100,accounts=33)]:
            with self.subTest(count=len(p['positions']),accounts=len(p['accounts'])):
                result = intraday_portfolio(p, now=NOW, history_loader=lambda *a,**k:self.fail('provider IO over limit'))
                self.assertEqual(result['reason'], 'intraday_resource_limit')
        for number in ('1e99999999', '1e-99999999', '9'*65, 'Infinity', 'NaN'):
            p = projection(); p['positions'][0]['quantity'] = number
            result = intraday_portfolio(p, now=NOW, history_loader=lambda *a,**k:self.fail('invalid quantity IO'))
            self.assertEqual(result['status'], 'unavailable')
