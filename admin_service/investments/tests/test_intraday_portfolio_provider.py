import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
import httpx
from investments.intraday_market import provider_intraday
from investments.tests.test_shared_market_history import MemoryRedis
from investments.tests.test_intraday_portfolio_valuation import NOW


def payload(*, currency='USD', interval='5m', kind='CRYPTOCURRENCY'):
    stamps = [int((NOW-timedelta(days=1)+timedelta(minutes=5*i)).timestamp()) for i in range(289)]
    return {'chart': {'error': None, 'result': [{'meta': {'currency': currency, 'dataGranularity': interval,
            'instrumentType': kind, 'exchangeTimezoneName': 'America/New_York',
            'currentTradingPeriod': {'regular': {'start': int((NOW-timedelta(days=2,hours=2)).timestamp()),
                                                'end': int((NOW-timedelta(days=1,hours=15)).timestamp())}}},
            'timestamp': stamps, 'indicators': {'quote': [{'close': [10+i for i in range(len(stamps))]}]}}]}}

class YahooIntradayTests(unittest.TestCase):
    def test_default_clock_matches_explicit_cutoff_for_fresh_and_cached_bars(self):
        expected, _ = self.call(payload())

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return NOW.astimezone(tz)

        with patch('investments.intraday_market.datetime', FixedClock), patch(
                'investments.market_history_cache._guard_redis', return_value=MemoryRedis()), httpx.Client(
                transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload()))) as client:
            for _ in range(2):
                self.assertEqual(provider_intraday('yahoo', 'ETH-USD', client=client), expected)

    def test_completed_five_minute_bars_are_not_refetched_every_minute(self):
        bars = [{'time': (NOW-timedelta(minutes=5)).isoformat(),
                 'as_of': (NOW-timedelta(minutes=5)).isoformat(),
                 'price':'100','source':'yahoo_5m_close'}]
        with patch('investments.intraday_market.cached_series', return_value={
                'data': {'currency':'USD','points':bars,'closed_intervals':[]},
                'stale':False}) as cache:
            self.assertEqual(provider_intraday('yahoo','ETH-USD',now=NOW)['status'],'available')
        self.assertEqual(cache.call_args.kwargs['fresh_for'], 300)

    def call(self, data, repeat=False):
        requests=[]
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json=data)
        with httpx.Client(transport=httpx.MockTransport(respond)) as client, patch(
                'investments.market_history_cache._guard_redis', return_value=MemoryRedis()):
            result=provider_intraday('yahoo','ETH-USD',now=NOW,client=client)
            if repeat:
                self.assertEqual(result, provider_intraday('yahoo','ETH-USD',now=NOW,client=client))
        return result, requests

    def test_completed_usd_bars_bounded_cached_and_not_fake_now_endpoint(self):
        result, requests=self.call(payload(), repeat=True)
        self.assertEqual(result['status'],'available')
        self.assertEqual(len(requests),1)
        self.assertEqual(requests[0].url.params['interval'],'5m')
        self.assertEqual(len(result['points']),287)
        self.assertEqual(result['points'][-1]['as_of'],(NOW-timedelta(minutes=5)).isoformat())
        self.assertEqual(result['currency'],'USD')

    def test_live_non_aligned_snapshot_is_dropped_not_labeled_completed_bar(self):
        data=payload()
        chart=data['chart']['result'][0]
        chart['timestamp'][-1]=int(NOW.timestamp())-17
        result,_=self.call(data)
        self.assertEqual(result['points'][-1]['as_of'],(NOW-timedelta(minutes=5)).isoformat())

    def test_weekend_equity_keeps_last_verified_friday_close(self):
        data=payload(kind='ETF')
        chart=data['chart']['result'][0]
        end=int(datetime(2026,12,11,21,tzinfo=timezone.utc).timestamp())
        chart['meta']['currentTradingPeriod']['regular']={'start':end-23400,'end':end}
        chart['timestamp']=[end-300,end]
        chart['indicators']['quote'][0]['close']=[20,999]
        result,requests=self.call(data)
        self.assertTrue(result['closed_weekend'])
        self.assertEqual(result['points'],[{'time':'2026-12-11T21:00:00+00:00',
            'as_of':'2026-12-11T21:00:00+00:00','price':'20','source':'yahoo_5m_close'}])

    def test_weekday_overnight_carry_is_verified_and_preserves_actual_close(self):
        data = payload(kind='ETF')
        chart = data['chart']['result'][0]
        end = int(datetime(2026, 12, 9, 21, tzinfo=timezone.utc).timestamp())
        chart['meta']['currentTradingPeriod']['regular'] = {'start': end-23400, 'end': end}
        chart['timestamp'] = [end-300, end]
        chart['indicators']['quote'][0]['close'] = [20, 999]
        now = datetime(2026, 12, 10, 12, tzinfo=timezone.utc)
        with httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=data))) as client, patch(
                'investments.market_history_cache._guard_redis', return_value=MemoryRedis()):
            result = provider_intraday('yahoo', 'SPY', now=now, client=client)
        self.assertEqual(result['closed_intervals'], [{
            'start': '2026-12-09T21:00:00+00:00', 'end': '2026-12-10T14:30:00+00:00',
            'quote_as_of': '2026-12-09T21:00:00+00:00'}])
        self.assertEqual(result['points'][-1]['price'], '20')

    def test_previous_session_end_snapshot_is_not_a_completed_1605_bar(self):
        data = payload(kind='ETF')
        chart = data['chart']['result'][0]
        wed_end = int(datetime(2026,12,9,21,tzinfo=timezone.utc).timestamp())
        thu_end = wed_end + 86400
        chart['meta']['currentTradingPeriod']['regular'] = {'start':thu_end-23400,'end':thu_end}
        chart['tradingPeriods'] = [[{'start':wed_end-23400,'end':wed_end}],
                                   [{'start':thu_end-23400,'end':thu_end}]]
        chart['timestamp'] = [wed_end-300, wed_end, thu_end-23400]
        chart['indicators']['quote'][0]['close'] = [20,999,21]
        now = datetime(2026,12,10,16,tzinfo=timezone.utc)
        with httpx.Client(transport=httpx.MockTransport(lambda request:httpx.Response(200,json=data))) as client, patch(
                'investments.market_history_cache._guard_redis',return_value=MemoryRedis()):
            result = provider_intraday('yahoo','SPY',now=now,client=client)
        self.assertEqual([p['price'] for p in result['points']], ['20','21'])
        self.assertEqual(result['closed_intervals'][0]['start'],'2026-12-09T21:00:00+00:00')

    def test_dst_weekend_closure_uses_new_york_open_not_fixed_utc_offset(self):
        # Friday before US spring DST -> Monday opens one UTC hour earlier.
        end = datetime(2026,3,6,21,tzinfo=timezone.utc)
        now = datetime(2026,3,8,12,tzinfo=timezone.utc)
        data = payload(kind='ETF')
        chart = data['chart']['result'][0]
        chart['meta']['currentTradingPeriod']['regular'] = {'start':int(end.timestamp())-23400,'end':int(end.timestamp())}
        chart['timestamp'] = [int(end.timestamp())-300]
        chart['indicators']['quote'][0]['close'] = [20]
        with httpx.Client(transport=httpx.MockTransport(lambda request:httpx.Response(200,json=data))) as client, patch(
                'investments.market_history_cache._guard_redis',return_value=MemoryRedis()):
            result = provider_intraday('yahoo','SPY',now=now,client=client)
        self.assertEqual(result['closed_intervals'][0]['end'],'2026-03-09T13:30:00+00:00')
        self.assertEqual(result['points'][0]['as_of'],end.isoformat())

    def test_unverified_closure_and_missing_final_close_never_get_carry_permission(self):
        for missing_meta in (False,True):
            data = payload(kind='ETF')
            chart = data['chart']['result'][0]
            end = int(datetime(2026,12,11,21,tzinfo=timezone.utc).timestamp())
            chart['meta']['currentTradingPeriod']['regular'] = {'start':end-23400,'end':end}
            if missing_meta:
                chart['meta'].pop('currentTradingPeriod')
            chart['timestamp'] = [end-600]
            chart['indicators']['quote'][0]['close'] = [20]
            result,_ = self.call(data)
            self.assertFalse(result['closed_weekend'])
            self.assertEqual(result['closed_intervals'],[])

    def test_provider_and_portfolio_keep_all_78_completed_monday_session_bars(self):
        from investments.portfolio_history import intraday_portfolio
        from investments.tests.test_intraday_portfolio_valuation import projection
        now = datetime(2026,12,14,21,6,tzinfo=timezone.utc)
        opened = int(now.replace(hour=14,minute=30).timestamp())
        data=payload(kind='ETF')
        chart=data['chart']['result'][0]
        chart['meta']['currentTradingPeriod']['regular']={'start':opened,'end':opened+23400}
        chart['timestamp']=[opened+300*i for i in range(79)]
        chart['indicators']['quote'][0]['close']=[100+i for i in range(79)]
        p=projection()
        p['positions']=p['positions'][1:]
        with httpx.Client(transport=httpx.MockTransport(lambda request:httpx.Response(200,json=data))) as client, patch(
                'investments.market_history_cache._guard_redis',return_value=MemoryRedis()):
            result=intraday_portfolio(p,now=now,history_loader=lambda provider,symbol,**kw:provider_intraday(provider,symbol,client=client,**kw))
        self.assertEqual(result['status'],'available')
        self.assertEqual(len(result['points']),78)
        self.assertEqual(result['points'][0]['time'],'2026-12-14T14:35:00+00:00')
        self.assertEqual(result['points'][-1]['time'],'2026-12-14T21:00:00+00:00')
        self.assertFalse(any(p.get('gap_before') for p in result['points']))

    def test_huge_decimal_quote_is_rejected_before_formatting(self):
        for raw in ('1e1000', '1e-1000', '9'*65):
            data=payload()
            data['chart']['result'][0]['indicators']['quote'][0]['close'][0]=raw
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.call(data)

    def test_next_session_metadata_can_verify_previous_regular_1600_close_overnight(self):
        data=payload(kind='ETF')
        chart=data['chart']['result'][0]
        end=int(datetime(2026,12,9,21,tzinfo=timezone.utc).timestamp())
        # Yahoo may already describe Thursday's session before it opens.
        chart['meta']['currentTradingPeriod']['regular']={'start':end+63000,'end':end+86400}
        chart['timestamp']=[end-300]
        chart['indicators']['quote'][0]['close']=[20]
        now=datetime(2026,12,10,12,tzinfo=timezone.utc)
        with httpx.Client(transport=httpx.MockTransport(lambda request:httpx.Response(200,json=data))) as client, patch(
                'investments.market_history_cache._guard_redis',return_value=MemoryRedis()):
            result=provider_intraday('yahoo','SPY',now=now,client=client)
        self.assertEqual(result['closed_intervals'],[{'start':'2026-12-09T21:00:00+00:00',
            'end':'2026-12-10T14:30:00+00:00','quote_as_of':'2026-12-09T21:00:00+00:00'}])

    def test_invalid_currency_interval_and_oversized_payload_rejected(self):
        for data in [payload(currency='USDT'), payload(interval='1d'), {'chart': 'x'*2100000}]:
            with self.subTest(data=str(data)[:60]), self.assertRaises(ValueError):
                self.call(data)
