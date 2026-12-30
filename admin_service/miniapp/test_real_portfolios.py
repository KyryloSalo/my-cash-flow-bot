"""Real-portfolio release acceptance: tracked sessions, PostgreSQL, synthetic money."""
import base64
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

from django.conf import settings
from django.contrib.sessions.middleware import SessionMiddleware
from django.db import connection
from django.http import HttpResponse
from django.test import Client, RequestFactory, TestCase, override_settings
from django.utils import timezone

from accounts.models import Account
from investments.capital import capital_snapshot
from investments.exchange import read_package, read_xlsx
from investments.models import InvestmentAccount, InvestmentEvent, InvestmentScope, Instrument
from investments.tests.finance_fixtures import ensure_finance_schema
from miniapp.auth import BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE, login_session, logout_session
from subscriptions.models import Subscription
from transactions.models import Transaction
from users.models import TelegramUser, UserAdminState

API = "/app/api/investments/"
ENTRY = "/app/api/dashboard-entry"


@override_settings(INVESTMENTS_REAL_ENABLED=True, INVESTMENTS_CANARY_ENABLED=False)
class RealPortfolioAcceptance(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        with connection.cursor() as cursor:
            fields = {c.name for c in connection.introspection.get_table_description(cursor, "transactions")}
        with connection.schema_editor() as editor:
            for field in Transaction._meta.local_fields:
                if field.column not in fields:
                    editor.add_field(Transaction, field)
        super().setUpClass()

    def setUp(self):
        self.user = TelegramUser.objects.create(tg_user_id=864001, lang='uk', base_currency='UAH')
        self.other = TelegramUser.objects.create(tg_user_id=864002, lang='uk', base_currency='UAH')
        for actor in (self.user, self.other):
            UserAdminState.objects.update_or_create(telegram_user=actor, defaults={'status': 'active'})
        self.plan = Subscription.objects.create(user=self.user, status='active', source='payment',
            started_at=timezone.now(), expires_at=timezone.now() + timedelta(days=10))
        self.login(self.user)

    def login(self, user, mode=BROWSER_AUTH_MODE):
        req = RequestFactory().get('/app/')
        SessionMiddleware(lambda request: HttpResponse()).process_request(req)
        login_session(req, user, auth_mode=mode)
        req.session.save()
        self.client = Client()
        self.client.cookies[settings.SESSION_COOKIE_NAME] = req.session.session_key
        self.refresh()

    def refresh(self):
        entry = self.client.get(ENTRY)
        self.assertEqual(entry.status_code, 200)
        self.assertEqual(entry.json()['investments_entry_url'], '/app/investments/')
        self.headers = {'HTTP_X_VYDNO_PORTFOLIO': entry.json()['investments_context']}

    def post(self, suffix, data, expected=200):
        result = self.client.post(API + suffix + '/', data, content_type='application/json', **self.headers)
        self.assertEqual(result.status_code, expected, result.content[:180])
        return result.json()

    def confirm(self, command):
        draft = self.post('prepare', command)
        return self.post('commit', {'draft_token': draft['draft_token']})

    def account(self, name='Broker', **options):
        self.confirm({'action': 'account', 'data': {'name': name, 'cash_mode': 'incomplete', **options}})
        return InvestmentAccount.objects.get(scope__is_demo=False, name=name)

    def state(self):
        response = self.client.get(API + 'state/?page=1', **self.headers)
        self.assertEqual(response.status_code, 200, response.content[:180])
        self.assertIn('no-store', response['Cache-Control'])
        return response.json()

    def test_r1_subscription_and_revocation(self):
        for status in ('trial', 'active', 'manual'):
            self.plan.status = status
            self.plan.save()
            self.refresh()
            self.assertEqual(self.state()['accounts'], [])
        self.plan.expires_at = timezone.now() - timedelta(days=1)
        self.plan.grace_expires_at = timezone.now() + timedelta(days=1)
        self.plan.save()
        self.refresh()
        self.assertEqual(self.state()['accounts'], [])
        self.assertContains(self.client.get('/app/investments/'), 'data-portfolio-read-only="true"')
        self.post('prepare', {'action': 'account', 'data': {'name': 'Denied'}}, 403)
        self.plan.grace_expires_at = None
        self.plan.save()
        self.assertEqual(self.client.get(API + 'state/', **self.headers).status_code, 403)
        self.plan.expires_at = timezone.now() + timedelta(days=1)
        self.plan.save()
        for changes in ({'status': 'inactive'}, {'status': 'banned'}, {'status': 'active', 'is_blocked': True}):
            UserAdminState.objects.filter(telegram_user=self.user).update(**changes)
            self.assertEqual(self.client.get(API + 'export/', **self.headers).status_code, 403)
            self.post('prepare', {}, 403)
        self.assertEqual(Client().get(API + 'state/').status_code, 403)
        self.assertFalse(InvestmentAccount.objects.exists())

    def test_r2_real_and_demo_cannot_cross_even_for_the_same_telegram_identity(self):
        for actor in (self.user, self.other):
            demo = InvestmentScope.objects.create(owner_user_id=actor.pk, is_demo=True)
            InvestmentAccount.objects.create(scope=demo, owner_user_id=actor.pk, name='Demo')
        self.assertEqual(self.state()['accounts'], [])
        self.assertEqual(self.client.get(API + 'state/').status_code, 409)
        stale_demo = self.client.post(API + 'prepare/', {'action': 'account', 'data': {'name': 'Old demo'}},
                                      content_type='application/json')
        self.assertEqual(stale_demo.status_code, 409)
        self.assertNotContains(self.client.get('/app/investments/'), 'data-investments-demo')
        draft = self.post('prepare', {'action': 'account', 'data': {'name': 'Real'}})
        old = self.headers
        with override_settings(INVESTMENTS_REAL_ENABLED=False, INVESTMENTS_CANARY_ENABLED=True,
                               INVESTMENTS_CANARY_TELEGRAM_IDS=[self.user.pk]):
            self.post('commit', {'draft_token': draft['draft_token']}, 409)
            self.assertEqual(self.client.get(API + 'state/').json()['accounts'][0]['name'], 'Demo')
        Subscription.objects.create(user=self.other, status='manual', source='admin')
        self.login(self.other, TELEGRAM_AUTH_MODE)
        self.assertEqual(self.client.get(API + 'export/', **old).status_code, 409)
        self.post('commit', {'draft_token': draft['draft_token']}, 400)
        self.assertEqual(self.state()['accounts'], [])
        self.assertEqual(InvestmentAccount.objects.filter(scope__is_demo=True).count(), 2)
        self.assertFalse(InvestmentAccount.objects.filter(scope__is_demo=False).exists())

    def test_r2_logout_during_export_discards_the_download_and_pending_draft(self):
        from investments.views import export_data

        self.account('Personal')
        draft = self.post('prepare', {'action': 'account', 'data': {'name': 'Not confirmed'}})

        def end_session(request):
            response = export_data(request)
            self.assertEqual(response.status_code, 200)
            logout_session(request, all_devices=True)
            return response

        with patch('investments.views.export_data', side_effect=end_session):
            response = self.client.get(API + 'export/', **self.headers)
        self.assertEqual(response.status_code, 409)
        self.assertNotIn('Content-Disposition', response)
        self.assertEqual(response.json()['error']['code'], 'portfolio_changed')
        self.assertEqual(self.client.get(API + 'state/', **self.headers).status_code, 403)
        self.post('commit', {'draft_token': draft['draft_token']}, 403)
        previous = self.headers
        self.login(self.user)
        self.assertNotEqual(previous, self.headers)
        rejected = self.post('commit', {'draft_token': draft['draft_token']}, 400)
        self.assertEqual(rejected['error']['code'], 'scope_changed')
        self.assertEqual(InvestmentAccount.objects.count(), 1)

    def test_r3_family_role_and_exit_invalidate_draft_and_export(self):
        self.account('Private')
        with connection.cursor() as c:
            c.execute("""INSERT INTO families (name,owner_user_id,status,created_at,updated_at)
                         VALUES ('Family',%s,'active',now(),now()) RETURNING id""", [self.user.pk])
            family = c.fetchone()[0]
            for uid, role in ((self.user.pk, 'owner'), (self.other.pk, 'member')):
                c.execute("""INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at)
                             VALUES (%s,%s,%s,'active',now(),now(),now())""", [family, uid, role])
        self.assertEqual(self.client.get(API + 'state/', **self.headers).status_code, 409)
        self.refresh()
        shared = self.account('Family')
        self.login(self.other)
        from subscriptions import billing
        from unittest.mock import patch
        self.assertTrue(billing.family_covers_billing(self.other))
        with patch.object(billing, "create_invoice") as invoice, patch.object(billing, "charge_wallet_payment") as charge:
            with self.assertRaisesRegex(ValueError, "Family access"):
                billing.build_bind_invoice(user_id=self.other.pk, trial_days=30)
            with self.assertRaisesRegex(ValueError, "Family access"):
                billing.build_recovery_invoice(user_id=self.other.pk)
            with self.assertRaisesRegex(ValueError, "Family access"):
                billing.retry_monobank_charge(user_id=self.other.pk, intent_key="family-retry")
            invoice.assert_not_called()
            charge.assert_not_called()
        self.assertEqual([a['name'] for a in self.state()['accounts']], ['Family'])
        self.post('prepare', {'action': 'archive', 'data': {'account_id': str(shared.pk)}}, 400)
        draft = self.post('prepare', {'action': 'account', 'data': {'name': 'Pending'}})
        self.assertEqual(self.client.get(API + 'export/', **self.headers).status_code, 200)
        with connection.cursor() as c:
            c.execute("UPDATE family_members SET status='left',left_at=now() WHERE user_id=%s", [self.other.pk])
        for method in ('state/', 'export/?format=xlsx'):
            self.assertEqual(self.client.get(API + method, **self.headers).status_code, 403)
        self.post('commit', {'draft_token': draft['draft_token']}, 403)
        Subscription.objects.create(user=self.other, status='manual', source='admin')
        self.refresh()
        self.post('commit', {'draft_token': draft['draft_token']}, 400)
        self.assertEqual(self.state()['accounts'], [])
        self.assertEqual(InvestmentAccount.objects.filter(scope__family_id=family).count(), 1)

    def test_r4_r9_linked_ledger_and_transfer_conservation(self):
        source = Account.objects.create(tg_user=self.user, label='Wallet', currency='USD', balance='500', account_type='main')
        legacy = Account.objects.create(tg_user=self.user, label='Prior', currency='USD', balance='250', account_type='investment')
        foreign = Account.objects.create(tg_user=self.other, label='Other', currency='USD', balance='20', account_type='main')
        broker = self.account(linked_account_id=source.pk, cash_mode='complete')
        self.post('prepare', {'action': 'legacy_link', 'data': {'account_id': str(broker.pk), 'linked_account_id': foreign.pk}}, 400)
        self.assertNotIn('Other', [a['name'] for a in self.state()['ledger_accounts']])
        event = dict(account_id=str(broker.pk), kind='deposit', trade_date='2025-01-02', amount='150',
                     source_account_id=str(source.pk), source_amount='150', currency='USD', fees=[])
        self.post('prepare', {'action': 'event', 'data': dict(event, currency='EUR', source_currency='USD')}, 400)
        self.confirm({'action': 'event', 'data': event})
        source.refresh_from_db()
        self.assertEqual(source.balance, Decimal('350'))
        self.confirm({'action': 'event', 'data': dict(event, kind='withdrawal', amount='50', source_amount='50', trade_date='2025-01-03')})
        source.refresh_from_db()
        legacy.refresh_from_db()
        self.assertEqual((source.balance, legacy.balance), (Decimal('400'), Decimal('250')))
        self.assertEqual(list(Transaction.objects.filter(account=source).values_list('type', flat=True)), ['transfer', 'transfer'])
        self.assertEqual(Decimal(self.state()['cash'][str(broker.pk)]['USD']), Decimal('100'))
        self.assertEqual([a['name'] for a in self.state()['legacy_accounts']], ['Prior'])
        self.post('prepare', {'action': 'legacy_link',
                              'data': {'account_id': str(broker.pk), 'linked_account_id': source.pk}}, 400)
        original = list(Transaction.objects.order_by('pk').values_list('pk', 'amount', 'account_id'))
        with capital_snapshot(self.user.pk) as before:
            self.assertEqual(Decimal(before['totals']['USD']), Decimal('100'))
        self.confirm({'action': 'legacy_link',
                      'data': {'account_id': str(broker.pk), 'linked_account_id': legacy.pk}})
        broker.refresh_from_db()
        legacy.refresh_from_db()
        self.assertEqual(broker.linked_account_id, legacy.pk)
        self.assertEqual(legacy.balance, Decimal('250'))
        self.assertEqual(Decimal(self.state()['cash'][str(broker.pk)]['USD']), Decimal('100'))
        self.assertEqual(self.state()['legacy_accounts'], [])
        with capital_snapshot(self.user.pk) as after:
            self.assertEqual(before['totals'], after['totals'])
        self.assertEqual(original, list(Transaction.objects.order_by('pk').values_list('pk', 'amount', 'account_id')))
        second = self.account('Another broker')
        self.post('prepare', {'action': 'legacy_link',
                              'data': {'account_id': str(second.pk), 'linked_account_id': legacy.pk}}, 400)
        self.post('prepare', {'action': 'account',
                              'data': {'name': 'Duplicate', 'linked_account_id': legacy.pk}}, 400)

    def buy(self, broker):
        return {'action': 'event', 'append_in_day': True, 'data': {
            'kind': 'buy', 'trade_date': '2025-01-02', 'account_id': str(broker.pk),
            'new_instrument': {'name': 'Example ETF', 'asset_type': 'etf', 'ticker': 'EXM', 'exchange': 'manual', 'currency': 'USD'},
            'quantity': '4', 'price': '25', 'buy_amount': '100', 'currency': 'USD',
            'fees': [{'amount': '1.25', 'currency': 'USD', 'payer': 'broker', 'category': 'broker'}]}}

    def test_r5_r6_trade_confirmation_edit_delete_and_retry(self):
        broker = self.account()
        buy = self.buy(broker)
        draft = self.post('prepare', buy)
        self.assertFalse(InvestmentEvent.objects.exists())
        self.assertFalse(Instrument.objects.exists())
        payload = {'draft_token': draft['draft_token']}
        result = self.post('commit', payload)
        self.assertEqual(self.post('commit', payload), result)
        self.assertEqual(InvestmentEvent.objects.count(), 1)
        self.assertEqual(Decimal(self.state()['cash'][str(broker.pk)]['USD']), Decimal('-101.25'))
        sale = dict(kind='sell', account_id=str(broker.pk), instrument_id=result['instrument_id'],
                    trade_date='2025-01-03', quantity='2', price='30', currency='USD', fees=[])
        self.confirm({'action': 'event', 'data': sale})
        event = InvestmentEvent.objects.get(kind='sell')
        edit = {'action': 'event', 'event_id': str(event.pk), 'expected_event_revision':1, 'data': dict(sale, quantity='1')}
        self.confirm(edit)
        self.assertEqual(Decimal(self.state()['positions'][0]['quantity']), Decimal('3'))
        self.confirm(dict(edit, delete=True, expected_event_revision=2))
        self.assertEqual(Decimal(self.state()['positions'][0]['quantity']), Decimal('4'))
        self.assertEqual(Decimal(self.state()['cash'][str(broker.pk)]['USD']), Decimal('-101.25'))

    def test_r5_r9_quantity_only_and_dividend_do_not_debit_the_wallet_twice(self):
        source = Account.objects.create(tg_user=self.user, label='Wallet', currency='USD',
                                        balance='500', account_type='main')
        broker = self.account(linked_account_id=source.pk, cash_mode='complete')
        self.confirm({'action': 'event', 'data': {
            'account_id': str(broker.pk), 'kind': 'deposit', 'trade_date': '2025-01-01',
            'amount': '150', 'source_account_id': str(source.pk), 'source_amount': '150',
            'currency': 'USD', 'fees': [],
        }})
        buy = self.buy(broker)
        del buy['data']['buy_amount']
        result = self.confirm(buy)
        self.assertEqual(Decimal(self.state()['cash'][str(broker.pk)]['USD']), Decimal('48.75'))
        self.confirm({'action': 'event', 'data': {
            'account_id': str(broker.pk), 'instrument_id': result['instrument_id'],
            'kind': 'dividend', 'trade_date': '2025-01-06', 'gross': '10', 'withheld': '1',
            'currency': 'USD', 'fees': [],
        }})
        source.refresh_from_db()
        self.assertEqual(source.balance, Decimal('350'))
        self.assertEqual(Decimal(self.state()['cash'][str(broker.pk)]['USD']), Decimal('57.75'))
        self.assertEqual(InvestmentEvent.objects.filter(kind='dividend').count(), 1)

    def test_r7_scoped_quote_and_missing_history(self):
        broker = self.account()
        buy = self.buy(broker)
        match = {'symbol': 'EXM', 'name': 'Example ETF', 'currency': 'USD'}
        with patch('investments.views.cached_yahoo_search', return_value=[match]):
            response = self.client.get(API + 'yahoo/suggest/', {'q': 'EXM'}, **self.headers)
            self.assertEqual(response.json()['matches'], [match])
        buy['data']['new_instrument']['exchange'] = 'yahoo'
        result = self.confirm(buy)
        query = {'instrument_id': result['instrument_id'], 'provider': 'yahoo', 'symbol': 'EXM', 'currency': 'USD', 'date': '2025-01-02'}
        hint = {'status': 'ok', 'price': '25.00', 'date': '2025-01-02'}
        with patch('investments.trade_close.historical_close', return_value=hint):
            self.assertEqual(self.client.get(API + 'trade-close/', query, **self.headers).json(), hint)
        with patch('investments.trade_close.historical_close', return_value={'status': 'missing', 'price': ''}) as close:
            response = self.client.get(API + 'trade-close/', query, **self.headers)
            self.assertEqual(response.json()['status'], 'missing')
            self.assertEqual(response.json()['price'], '')
            response = self.client.get(API + 'trade-close/', dict(query, symbol='OTHER'), **self.headers)
            self.assertEqual(response.status_code, 400)
            self.assertEqual(close.call_count, 1)
        self.assertEqual(self.client.get(API + 'report/jobs/', **self.headers).status_code, 503)
        self.post('prepare', {'action': 'profile', 'data': {}}, 400)

    def test_trade_close_uses_full_daily_history_for_a_past_weekend(self):
        from datetime import datetime, timezone as tz
        from investments.tests.test_shared_market_history import MemoryRedis

        # A century of synthetic trading days exceeds both the old 800-bar
        # cap and the shared cache budget with per-row metadata.
        friday = datetime(2021, 10, 29, 14, tzinfo=tz.utc)
        sessions = [friday - timedelta(days=i) for i in reversed(range(36525))]
        stamps = [int(d.timestamp()) for d in sessions if d.weekday() < 5]
        prices = [12.25] * len(stamps)
        prices[1] = 0
        prices[-1] = 123.45
        chart = {'meta': dict(symbol='MCD', currency='USD', exchangeTimezoneName='America/New_York',
                              instrumentType='EQUITY', exchangeName='NYQ', priceHint=2, dataGranularity='1d'),
                 'timestamp': stamps, 'indicators': {'quote': [{'close': prices}]}}
        query = dict(provider='yahoo', symbol='MCD', currency='USD')

        def lookup(day):
            response = self.client.get(API + 'trade-close/', dict(query, date=day), **self.headers)
            self.assertEqual(response.status_code, 200)
            return response.json()

        redis = MemoryRedis()
        with (patch('investments.market_history_cache._guard_redis', return_value=redis),
              patch('miniapp.yahoo_quotes._guard_redis', return_value=redis),
              patch('investments.trade_close.httpx.Client') as client):
            get = client.return_value.__enter__.return_value.get
            get.return_value.json.return_value = {'chart': {'result': [chart]}}
            exact = lookup('2021-10-29')
            self.assertEqual(exact, {'symbol': 'MCD', 'currency': 'USD', 'date': '2021-10-29',
                                     'price': '123.45', 'status': 'exact', 'source': 'yahoo_daily_close'})
            self.assertEqual(lookup('2021-10-30'), {**exact, 'status': 'previous'})
            self.assertEqual(lookup('2021-11-01')['status'], 'missing')
            self.assertEqual(lookup('1950-01-03')['price'], '12.25')
            get.assert_called_once()
            self.assertEqual(get.call_args.kwargs['params'], {'range': 'max', 'interval': '1d', 'events': 'splits'})
        self.assertFalse(InvestmentEvent.objects.exists())

    def test_r8_csv_selection_cancel_repeat_and_filtered_exports(self):
        broker = self.account()
        instrument = self.confirm(self.buy(broker))['instrument_id']
        content = ('id,account_id,instrument_id,kind,trade_date,quantity,price,currency,sequence\n'
                   'a,src,etf,buy,2025-01-06,1,31,USD,0\nb,src,etf,buy,2025-01-07,2,32,USD,0\n')
        parsed = self.post('import/parse', {'filename': 'buys.csv', 'content': base64.b64encode(content.encode()).decode()})
        self.assertEqual(parsed['row_count'], 2)
        package = deepcopy(parsed['package'])
        package['events'] = package['events'][1:]
        command = {'action': 'import', 'data': {'package': package, 'account_map': {'src': str(broker.pk)}, 'instrument_map': {'etf': instrument}}}
        self.post('prepare', command)
        self.assertEqual(InvestmentEvent.objects.count(), 1)
        self.confirm(command)
        self.confirm(command)
        self.assertEqual(InvestmentEvent.objects.count(), 2)
        second = self.account('Excluded')
        other = self.buy(second)
        other['data']['new_instrument'].update(name='Other ETF', ticker='ZZZ')
        other['data']['trade_date'] = '2025-01-06'
        self.confirm(other)
        for fmt, reader in (('csv', read_package), ('xlsx', read_xlsx)):
            query = {'format': fmt, 'from': '2025-01-05', 'to': '2025-01-08',
                     'kind': 'buy', 'account_ids': str(broker.pk)}
            response = self.client.get(API + 'export/', query, **self.headers)
            self.assertEqual(response.status_code, 200, response.content[:160])
            package = reader(response.content)
            self.assertEqual([e['trade_date'] for e in package['events']], ['2025-01-07'])
            self.assertEqual([a['name'] for a in package['accounts']], ['Broker'])
            self.assertEqual([i['id'] for i in package['instruments']], [instrument])
            for key in ('prices', 'rates', 'lots', 'allocations', 'annual_results'):
                self.assertFalse(package.get(key), key)
            full = reader(self.client.get(API + 'export/', {'format': fmt}, **self.headers).content)
            self.assertEqual(len(full['accounts']), 2)
            self.assertEqual(len(full['events']), 3)
            self.assertFalse(full.get('annual_results'))
