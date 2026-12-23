from datetime import datetime, timezone
from django.test import SimpleTestCase
from investments import paging, trade_close
from investments.money import DomainError


class TradeRangeTests(SimpleTestCase):
    def test_private_year_uses_full_replay_not_a_page_or_another_account(self):
        sale = dict(id='old', account_id='mine', instrument_id='i', currency='USD',
                    trade_date='2025-01-02', kind='sell', quantity='0.5', price='810')
        replayed = dict(gross='405', fees=[dict(currency='USD', amount='1')],
                        allocations=[dict(cost_currency='389.80', fee_costs={'USD': '0.3'})],
                        profit_currency='USD', profit_native='14.20')
        events = [sale, dict(sale, id='x', account_id='other'), dict(sale, id='y', trade_date='2026-01-01'),
                  dict(sale, id='div', kind='dividend', currency='EUR'),
                  dict(sale, id='fix', kind='dividend_correction', currency='EUR')]
        audit = {key: replayed for key in ('old', 'x', 'y')}
        audit.update(div={'gross': '3.68'}, fix={'gross': '-0.15'})
        source = dict(events=events, instruments=[], replay={'events': audit})
        query = dict(page='1', page_size='1', account_id='mine', year='2025', capital_year='1')
        self.assertNotIn('annual', paging.page_state(source, query))
        first = paging.page_state(source, query, private_dates=True)
        self.assertEqual([r['id'] for r in first['events']], ['fix'])
        annual = first['annual']
        self.assertEqual(annual['year'], '2025')
        self.assertEqual(annual['dividends'], {'EUR': '3.53'})
        self.assertEqual(annual['gains'], {'USD': '14.20'})
        self.assertEqual(annual['count'], 1)
        self.assertEqual(len(annual['sales']), 1)
        row = annual['sales'][0]
        self.assertEqual((row['id'], row['net'], row['cost'], row['profit']), ('old', '404', '389.80', '14.20'))
        self.assertNotIn('allocations', row)
        self.assertNotIn('old', first['replay']['events'])
        for incomplete in [dict(allocations=[dict(cost_currency=None)], profit_native=None),
                           dict(allocations=[dict(cost_currency='389.80', fee_costs={'GBP': '0.2'})]),
                           dict(fees=[dict(currency='EUR', amount='2')], profit_native=None)]:
            partial_events = {**audit, 'old': {**replayed, **incomplete}}
            partial = {**source, 'replay': {'events': partial_events}}
            result = paging.page_state(partial, query, private_dates=True)['annual']
            self.assertEqual(result['gains'], {'USD': None})
            self.assertIsNone(result['sales'][0]['profit'])
            self.assertIsNone(result['sales'][0]['net' if 'fees' in incomplete else 'cost'])
        events.append(dict(sale, id='next', currency='EUR'))
        audit['next'] = dict(gross='7.80', fees=[], profit_currency='EUR', profit_native='-0.20',
                             allocations=[dict(cost_currency='8')])
        annual = paging.page_state(source, query, private_dates=True)['annual']
        self.assertEqual(annual['gains'], {'USD': '14.20', 'EUR': '-0.20'})
        self.assertTrue(annual['has_more'])
        self.assertEqual([row['id'] for row in annual['sales']], ['next'])
        later = paging.page_state(source, dict(query, sale_page='2'), private_dates=True)['annual']
        self.assertEqual([row['id'] for row in later['sales']], ['old'])
        self.assertFalse(later['has_more'])
        for year in ('', '20', '20xx', '0000'):
            with self.assertRaises(DomainError):
                paging.page_state(source, dict(query, year=year), private_dates=True)

    def test_private_detail_narrows_authorized_page_without_enriching_markers(self):
        old = dict(id='old', account_id='mine', instrument_id='i', currency='USD',
                   trade_date='2025-01-01', kind='buy', quantity='2', price='3', note='only in detail')
        newer = [dict(old, id=str(i), trade_date='2026-01-01') for i in range(51)]
        source = dict(events=[old, *newer], instruments=[], replay={'events': {'old': {'gross': '6'}}})
        query = {'page': '1', 'account_id': 'mine', 'event_id': 'old'}
        self.assertNotIn(old, paging.page_state(source, query)['events'])
        detail = paging.page_state(source, query, private_dates=True)
        self.assertEqual(detail['events'], [old])
        self.assertEqual(detail['replay']['events'], {'old': {'gross': '6'}})
        self.assertNotIn('note', detail['chart_trades'][0])
        for excluded in [dict(account_id='other'), dict(event_id='forged'), dict(kind='sell')]:
            self.assertEqual(paging.page_state(source, {**query, **excluded}, private_dates=True)['events'], [])

    def test_weekend_asset_uses_friday_session_not_24h_portfolio_carry(self):
        from unittest.mock import patch
        import httpx
        from investments.intraday_market import provider_intraday
        from investments.tests.test_intraday_portfolio_provider import payload, MemoryRedis
        data = payload(kind='EQUITY')
        chart = data['chart']['result'][0]
        chart['meta']['symbol'] = 'MSFT'
        friday = int(datetime(2026, 12, 11, 21, tzinfo=timezone.utc).timestamp())
        chart['meta']['currentTradingPeriod']['regular'] = {'start': friday-23400, 'end': friday}
        chart['timestamp'] = [friday-600, friday-300, friday]
        chart['indicators']['quote'][0]['close'] = [411, 412, 999]
        now = datetime(2026, 12, 13, 16, tzinfo=timezone.utc)
        with httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=data))) as client, \
                patch('investments.market_history_cache._guard_redis', return_value=MemoryRedis()):
            raw = provider_intraday('yahoo', 'MSFT', now=now, client=client)
        self.assertEqual(len(raw['points']), 1)
        prices = trade_close.session_bars(raw, 'yahoo', 'MSFT', 'USD', now=now)
        self.assertEqual([row['price'] for row in prices], ['411', '412'])

    def test_range_filters_before_pagination_and_funding_cutoff(self):
        events = [{'id': str(i), 'kind': 'deposit', 'account_id': 'a',
                   'trade_date': '2026-01-01' if i == 1 else '2026-02-01'} for i in range(100)]
        source = {'events': events, 'instruments': []}
        query = {'from': '2026-01-01', 'to': '2026-01-01'}
        result = paging.page_state(source, query, private_dates=True)
        self.assertEqual(result['events'], [events[1]])
        self.assertEqual(result['funding_events'], [events[1]])
        self.assertFalse(result['event_page']['has_more'])
        self.assertEqual(paging.page_state(source, query)['event_page']['total'], 100)
        with self.assertRaises(DomainError):
            paging.page_state(source, dict(query, to='2025-01-01'), private_dates=True)

    def test_exchange_intraday_keeps_one_real_session_after_dst_switch(self):
        def bar(t):
            return dict(time=t, as_of=t, price='410.50')
        data = dict(status='available', symbol='MSFT', currency='USD', stale=False, zone='America/New_York',
                    provider='yahoo', points=[bar('2026-03-06T21:00:00+00:00'),
                    bar('2026-03-09T13:35:00+00:00'), bar('2026-03-09T13:40:00+00:00')])
        now = datetime(2026, 3, 9, 13, 42, tzinfo=timezone.utc)
        selected = trade_close.session_bars(data, 'yahoo', 'MSFT', 'USD', now=now)
        self.assertEqual([p['time'] for p in selected], ['2026-03-09T13:35:00+00:00', '2026-03-09T13:40:00+00:00'])
        self.assertEqual(trade_close.session_bars(data, 'yahoo', 'MSFT', 'GBP', now=now), [])
        self.assertEqual(trade_close.session_bars(dict(data, stale=True), 'yahoo', 'MSFT', 'USD', now=now), [])

    def test_crypto_window_does_not_cut_at_midnight(self):
        data = dict(status='available', symbol='BTCUSDT', currency='USDT', stale=False, provider='binance',
                    points=[dict(time=t, as_of=t, price='100.10') for t in (
                        '2026-03-08T23:55:00+00:00','2026-03-09T23:55:00+00:00',
                        '2026-03-10T00:05:00+00:00','2026-03-10T00:15:00+00:00')])
        selected = trade_close.session_bars(data, 'binance', 'BTCUSDT', 'USDT',
                                             now=datetime(2026, 3, 10, 0, 10, tzinfo=timezone.utc))
        self.assertEqual([p['time'] for p in selected], ['2026-03-09T23:55:00+00:00', '2026-03-10T00:05:00+00:00'])
