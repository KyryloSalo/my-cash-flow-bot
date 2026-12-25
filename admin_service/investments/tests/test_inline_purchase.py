from decimal import Decimal
from typing import TypedDict
from django.test import TestCase
from investments.engine import _InsufficientCash
from investments.demo import demo_context
from investments.models import InvestmentScope, InvestmentAccount, Instrument, InvestmentEvent
from investments.services import prepare, commit
from investments.money import DomainError
from investments.tests.finance_fixtures import ensure_finance_schema


class PurchaseCommand(TypedDict):
    action: str
    append_in_day: bool
    data: dict


class InlinePurchaseTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        self.scope = InvestmentScope.objects.create(owner_user_id=99071, is_demo=True)
        self.account = InvestmentAccount.objects.create(scope=self.scope, owner_user_id=99071, name='Synthetic', cash_mode='incomplete')
        self.command: PurchaseCommand = {'action': 'event', 'append_in_day': True, 'data': {'account_id': str(self.account.pk), 'kind': 'buy',
            'trade_date': '2026-12-03', 'quantity': '10', 'price': '780.00', 'currency': 'USD',
            'new_instrument': {'name': 'Synthetic ETF', 'asset_type': 'etf', 'ticker': 'CSPX.L', 'currency': 'USD', 'exchange': 'yahoo'},
            'price_estimate': {'source': 'yahoo_daily_close', 'date': '2026-12-03', 'symbol': 'CSPX.L'}}}

    def test_manual_asset_types_are_atomic_and_never_become_provider_listings(self):
        data = self.command['data']
        del data['price_estimate']
        with demo_context(99071):
            for index, kind in enumerate(('crypto', 'other')):
                spec = dict(name='Private ' + kind, asset_type=kind, ticker='OWN' + str(index),
                            currency='USD', exchange='yahoo')
                data['new_instrument'] = spec
                with self.assertRaises(DomainError) as caught:
                    prepare(99071, self.command, compact=True)
                self.assertEqual(caught.exception.code, 'invalid_instrument')
                spec['exchange'] = 'manual'
                draft = prepare(99071, self.command, compact=True)
                self.assertEqual(Instrument.objects.count(), index)
                self.assertEqual(InvestmentEvent.objects.count(), index)
                first = commit(99071, draft, key='own-' + kind, compact=True)
                self.assertEqual(commit(99071, draft, key='own-' + kind, compact=True), first)
                item = Instrument.objects.get(name=spec['name'], scope=self.scope)
                self.assertEqual(item.asset_type, kind)
                self.assertEqual(item.listings, [dict(ticker=spec['ticker'], currency='USD', exchange='manual')])
                self.assertEqual(InvestmentEvent.objects.count(), index + 1)

    def test_atomic_inline_purchase_and_retry(self):
        with demo_context(99071):
            draft = prepare(99071, self.command, compact=True)
            self.assertFalse(Instrument.objects.exists())
            first = commit(99071, draft, key='first', compact=True)
            self.assertEqual(commit(99071, draft, key='first', compact=True), first)
            commit(99071, prepare(99071, self.command, compact=True), key='second', compact=True)
        self.assertEqual(Instrument.objects.count(), 1)
        self.assertEqual(InvestmentEvent.objects.count(), 2)
        self.assertEqual(InvestmentEvent.objects.first().payload['price_estimate'], self.command['data']['price_estimate'])

    def test_separate_fee_currency_and_no_mutation_on_wrong_currency_shortfall(self):
        from investments.services import state
        self.account.cash_mode = 'complete'
        self.account.opening_cash = [
            {'currency': code, 'amount': amount, 'date': '2026-12-01'}
            for code, amount in [('USD', '10000'), ('EUR', '5')]
        ]
        self.account.save()
        fee = dict(amount='6', currency='EUR', paid_date='2026-12-03', payer='broker', category='broker')
        self.command['data']['fees'] = [fee]
        with demo_context(99071):
            with self.assertRaises(DomainError) as rejected:
                prepare(99071, self.command, compact=True)
            self.assertEqual(rejected.exception.code, 'insufficient_cash')
            self.assertEqual(getattr(rejected.exception, 'currency'), 'EUR')
            self.assertFalse(InvestmentEvent.objects.exists())
            self.assertFalse(Instrument.objects.exists())
            fee['amount'] = '2'
            draft = prepare(99071, self.command, compact=True)
            self.assertFalse(InvestmentEvent.objects.exists())
            commit(99071, draft, key='separate-fee', compact=True)
            cash = state(99071)['cash'][str(self.account.pk)]
            self.assertEqual(Decimal(cash['USD']), Decimal('2200'))
            self.assertEqual(Decimal(cash['EUR']), Decimal('3'))
            self.assertEqual(InvestmentEvent.objects.count(), 1)

    def test_manual_and_catalog_do_not_silently_duplicate_a_known_symbol(self):
        with demo_context(99071):
            commit(99071, prepare(99071, self.command, compact=True), key='first', compact=True)
            self.command['data'].pop('price_estimate')
            self.command['data']['new_instrument']['exchange'] = 'manual'
            with self.assertRaisesMessage(DomainError, 'наявний інструмент'):
                prepare(99071, self.command, compact=True)
            self.assertEqual(Instrument.objects.count(), 1)
            self.assertEqual(InvestmentEvent.objects.count(), 1)

    def test_bad_edit_identifier_is_a_validation_error(self):
        with demo_context(99071), self.assertRaises(DomainError):
            prepare(99071, {'action':'event','event_id':'bad','expected_event_revision':1,
                'data': {'kind':'buy', 'price':'1', 'instrument_id':'bad', 'quantity':'1',
                         'account_id':str(self.account.pk), 'currency':'USD', 'trade_date':'2026-12-03'}}, compact=True)

    def test_shortfall_preserves_opening_cash(self):
        self.account.cash_mode = 'complete'
        self.account.opening_cash = [{'currency': 'USD', 'amount': '100', 'date': '2026-12-01'}]
        self.account.save()
        with demo_context(99071):
            with self.assertRaises(_InsufficientCash) as rejected:
                prepare(99071, self.command, compact=True)
        self.assertEqual(rejected.exception.code, 'insufficient_cash')
        self.assertEqual(rejected.exception.shortfall, '7700.00')
        self.assertEqual(rejected.exception.currency, 'USD')
        self.assertEqual(rejected.exception.date, '2026-12-03')
        self.account.refresh_from_db()
        self.assertEqual(self.account.opening_cash[0]['amount'], '100')
        self.assertFalse(Instrument.objects.exists())

    def test_compact_receipt_opens_exact_instrument(self):
        with demo_context(99071):
            draft = prepare(99071, self.command, compact=True)
            result = commit(99071, draft, key='receipt', compact=True)
        self.assertEqual(result['instrument_id'], str(Instrument.objects.get().pk))

    def test_edit_removes_estimate_and_delete_preserves_reference(self):
        with demo_context(99071):
            commit(99071, prepare(99071, self.command, compact=True), key='buy', compact=True)
            event = InvestmentEvent.objects.get()
            command = {'action': 'event', 'event_id': str(event.pk), 'expected_event_revision': 1,
                       'data': {**event.payload, 'price': '779,50', 'quantity': '10,0'}}
            draft = prepare(99071, command, compact=True)
            self.assertNotIn('price_estimate', draft['command']['data'])
            commit(99071, draft, key='edit', compact=True)
            event.refresh_from_db()
            self.assertEqual(event.payload['price'], '779.50')
            command = {'action': 'event', 'delete': True, 'event_id': str(event.pk), 'data': event.payload}
            commit(99071, prepare(99071, command, compact=True), key='delete', compact=True)
        event.refresh_from_db()
        self.assertIsNotNone(event.deleted_at)
        self.assertEqual(Instrument.objects.count(), 1)

    def test_invalid_commit_rolls_back_inline_reference(self):
        self.account.cash_mode = 'complete'
        self.account.save()
        with demo_context(99071):
            with self.assertRaises(DomainError):
                commit(99071, self.command, key='bad', expected_revision=0, compact=True)
        self.assertFalse(Instrument.objects.exists())
        self.assertFalse(InvestmentEvent.objects.exists())

    def test_real_scope_and_foreign_account_rejected(self):
        with self.assertRaises(DomainError):
            prepare(99071, self.command, compact=True)
        self.command['data']['account_id'] = str(InvestmentAccount.objects.create(
            scope=InvestmentScope.objects.create(owner_user_id=99072, is_demo=True), owner_user_id=99072, name='Other').pk)
        with demo_context(99071):
            with self.assertRaises(DomainError):
                prepare(99071, self.command, compact=True)
        self.assertFalse(Instrument.objects.exists())

    def test_estimate_for_wrong_listing_or_future_date_rejected(self):
        with demo_context(99071):
            for estimate in [{'source': 'yahoo_daily_close', 'symbol': 'MSFT', 'date': '2026-12-03'},
                             {'source': 'yahoo_daily_close', 'symbol': 'CSPX.L', 'date': '2026-12-04'}]:
                self.command['data']['price_estimate'] = estimate
                with self.assertRaises(DomainError):
                    prepare(99071, self.command, compact=True)

    def test_shortfall_wire_is_canary_only(self):
        import json
        from investments.views import _error
        error = _InsufficientCash('insufficient_cash', 'Недостатньо коштів.')
        error.shortfall, error.currency, error.date = '12.50', 'USD', '2026-12-03'
        self.assertNotIn('shortfall', json.loads(_error(error).content)['error'])
        with demo_context(99071):
            self.assertEqual(json.loads(_error(error).content)['error']['shortfall'], '12.50')

    def test_canary_trade_close_returns_usdt_quote_without_converting_it_to_usd(self):
        import json
        from types import SimpleNamespace
        from unittest.mock import patch
        from django.test import RequestFactory
        from investments.views import trade_close

        query = {'provider': 'binance', 'symbol': 'BTCUSDT', 'currency': 'USDT', 'date': '2025-12-03'}
        point = {'price': '123.45', 'currency': 'USDT', 'as_traded': True, 'source': 'binance_daily_close'}
        series = {'stale': False, 'data': {'zone': 'UTC', 'points': {query['date']: point}}}
        with (
            demo_context(99071),
            patch('investments.views._access', return_value=SimpleNamespace(pk=99071)),
            patch('investments.views.quote_retry_after', return_value=0),
            patch('investments.market_history_cache.cached_series', return_value=series) as cache,
        ):
            def request(**override):
                return trade_close(RequestFactory().get('/app/api/investments/trade-close/', {**query, **override}))

            response = request()
            self.assertEqual(response.status_code, 200)
            self.assertEqual(json.loads(response.content), {
                'status': 'exact', 'symbol': 'BTCUSDT', 'date': '2025-12-03', 'currency': 'USDT',
                'price': '123.45', 'source': 'binance_daily_close',
            })
            cache.reset_mock()
            for override in ({'symbol': 'BTC.USDT'}, {'currency': 'usdt'}, {'currency': 'US/DT'}, {'provider': 'yahoo'}):
                self.assertEqual(request(**override).status_code, 400)
            cache.assert_not_called()
        self.assertFalse(InvestmentEvent.objects.exists())

    def test_trade_close_rate_limit_preserves_429(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        from django.test import RequestFactory
        from investments.views import trade_close
        request = RequestFactory().get('/app/api/investments/trade-close/', {'provider': 'yahoo', 'symbol': 'CSPX.L', 'currency': 'USD', 'date': '2026-12-03'})
        with demo_context(99071), patch('investments.views._access', return_value=SimpleNamespace(pk=99071)), patch('investments.views.quote_retry_after', return_value=9):
            result = trade_close(request)
        self.assertEqual(result.status_code, 429)
        self.assertEqual(result['Retry-After'], '9')

    def test_provider_429_retry_after_is_preserved(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        from django.test import RequestFactory
        import httpx
        from investments.views import trade_close
        request = RequestFactory().get('/app/api/investments/trade-close/', {'provider': 'yahoo', 'symbol': 'CSPX.L', 'currency': 'USD', 'date': '2026-12-03'})
        response = httpx.Response(429, headers={'Retry-After': '45'}, request=httpx.Request('GET', 'https://example.invalid'))
        error = httpx.HTTPStatusError('rate limit', request=response.request, response=response)
        with demo_context(99071), patch('investments.views._access', return_value=SimpleNamespace(pk=99071)), patch('investments.views.quote_retry_after', return_value=0), patch('investments.market_history_cache.cached_series', side_effect=error):
            result = trade_close(request)
        self.assertEqual(result.status_code, 429)
        self.assertEqual(result['Retry-After'], '45')

    def test_same_listing_with_conflicting_type_cannot_duplicate(self):
        with demo_context(99071):
            commit(99071, prepare(99071, self.command, compact=True), key='buy', compact=True)
            self.command['data']['new_instrument']['asset_type'] = 'stock'
            with self.assertRaises(DomainError):
                prepare(99071, self.command, compact=True)
        self.assertEqual(Instrument.objects.count(), 1)

    def test_explicit_null_estimate_is_not_provenance(self):
        self.command['data']['price_estimate'] = None
        with demo_context(99071):
            with self.assertRaises(DomainError):
                prepare(99071, self.command, compact=True)

    def test_new_binance_listing_accepts_its_own_close_and_rejects_wrong_units(self):
        from unittest.mock import patch
        data = self.command['data']
        del data['new_instrument']
        data.update(currency='USDT', binance_symbol='BTCUSDT', price_estimate={
            'source': 'binance_daily_close', 'date': data['trade_date'], 'symbol': 'BTCUSDT'})
        listing = {'symbol':'BTCUSDT','base_asset':'BTC','quote_asset':'USDT'}
        with demo_context(99071), patch('investments.binance.resolve_symbol', return_value=listing):
            draft = prepare(99071, self.command, compact=True)
            result = commit(99071, draft, key='crypto', compact=True)
            self.assertEqual(InvestmentEvent.objects.get().payload['price_estimate'], data['price_estimate'])
            data.pop('price_estimate')
            data.pop('binance_symbol')
            data.update(instrument_id=result['instrument_id'], currency='USD')
            with self.assertRaises(DomainError):
                prepare(99071, self.command, compact=True)

    def test_manual_without_ticker_round_trip_does_not_require_invented_symbol(self):
        data = self.command['data']
        data.pop('price_estimate')
        data['new_instrument'].update(exchange='manual', ticker='')
        with demo_context(99071):
            for key in ('one', 'two'):
                commit(99071, prepare(99071, self.command, compact=True), key=key, compact=True)
        self.assertEqual(Instrument.objects.get().listings[0]['ticker'], '')
        self.assertEqual(InvestmentEvent.objects.count(), 2)