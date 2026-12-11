import hashlib
import json
import threading
from datetime import date, timedelta
from io import StringIO
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from unittest.mock import patch

from django.core.management import CommandError, call_command
from django.db import connection, connections
from django.test import TestCase, TransactionTestCase, override_settings
from django.utils import timezone

from accounts.models import Account
from investments.models import InvestmentEvent, InvestmentScope
from transactions.models import Transaction
from users.models import TelegramUser, UserAdminState, UserAuthIdentity, UserAuthSession


class ProvisioningFixture:
    def setUp(self):
        self.cwd = TemporaryDirectory()
        self.addCleanup(self.cwd.cleanup)
        self.bundle_path = Path(self.cwd.name) / 'bundle.json'
        today = timezone.localdate()
        close_day = (today - timedelta(days=1)).isoformat()
        start = (today - timedelta(days=730)).isoformat()
        self.cohort = [dict(handle=f'fixture_{index}', telegram_id=uid)
                       for index, uid in enumerate((881201, 881202), start=1)]
        plans = []
        symbols = 'AAPL MSFT NVDA SPY QQQ GLD BND VXUS BTC-USD ETH-USD'.split()
        quote = dict(price='100', currency='USD', source='yahoo_daily_close',
                     as_of=close_day + 'T18:00:00+00:00')
        for index, binding in enumerate(self.cohort, start=1):
            uid = binding['telegram_id']
            user = TelegramUser.objects.create(tg_user_id=uid, username=binding['handle'])
            UserAdminState.objects.create(telegram_user=user, status=UserAdminState.Status.ACTIVE)
            now = timezone.now()
            identity = UserAuthIdentity.objects.create(
                telegram_user=user, provider='telegram_oidc', subject=f'fixture-{index}',
                profile={'id': uid, 'preferred_username': binding['handle']},
                first_authenticated_at=now, last_authenticated_at=now)
            UserAuthSession.objects.create(telegram_user=user, identity=identity, auth_mode='telegram_oidc',
                                           token_hash=f'fixture-{index}', expires_at=now + timedelta(hours=1),
                                           last_seen_at=now)
            Account.objects.create(tg_user=user, label=f'Real wallet {index}', currency='USD', balance='55')
            InvestmentScope.objects.create(owner_user_id=uid)
            events = [dict(instrument_id=symbol, sequence=step * len(symbols) + offset,
                           kind='sell' if step % 5 == 4 else 'buy', trade_date=close_day,
                           quantity=str(index), price='100', currency='USD', close_as_of=quote['as_of'],
                           close_source=quote['source'])
                      for step in range(40) for offset, symbol in enumerate(symbols, start=1)]
            plans.append(dict(tester=index, synthetic=True, opening_date=start, opening_cash='120000',
                              valuation_date=today.isoformat(), events=events))
        self.bundle = dict(version=1, cohort=self.cohort, valuation_date=today.isoformat(),
                           plans=plans, observations={symbol: {close_day: quote} for symbol in symbols})

    def write_bundle(self):
        raw = json.dumps(self.bundle).encode('utf8')
        self.bundle_path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def invoke(self, *, apply=False, confirmation=None, sha=None):
        digest = self.write_bundle()
        args = ['--bundle', str(self.bundle_path), '--sha256', sha or digest]
        if apply:
            args += ['--apply', '--confirm', confirmation if confirmation is not None else digest]
        output = StringIO()
        call_command('provision_investments_demo', *args, stdout=output)
        return json.loads(output.getvalue())


@override_settings(INVESTMENTS_CANARY_ENABLED=False, INVESTMENTS_CANARY_TELEGRAM_IDS=(881201, 881202))
class ProvisionDemoTests(ProvisioningFixture, TestCase):
    @override_settings(INVESTMENTS_CANARY_TELEGRAM_IDS=(881202,))
    def test_single_stage_creates_only_its_verified_demo_and_preserves_real_wallets(self):
        self.bundle['cohort'] = self.cohort[1:]
        self.bundle['plans'] = self.bundle['plans'][1:]
        UserAuthSession.objects.filter(telegram_user_id=881201).update(revoked_at=timezone.now())
        accounts_before = list(Account.objects.order_by('pk').values())
        real_before = list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values())
        self.assertEqual(self.invoke()['status'], 'ready')
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        receipt = self.invoke(apply=True)
        self.assertEqual((receipt['status'], receipt['portfolios']), ('seeded', 1))
        scope = InvestmentScope.objects.get(is_demo=True)
        self.assertEqual(scope.owner_user_id, 881202)
        self.assertEqual(scope.events.count(), 400)
        self.assertEqual(self.invoke(apply=True)['status'], 'already_seeded')
        self.assertEqual(accounts_before, list(Account.objects.order_by('pk').values()))
        self.assertEqual(real_before, list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values()))
        self.assertFalse(Transaction.all_objects.exists())

    def test_read_only_preflight_atomic_import_and_identical_retry(self):
        real_before = list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values())
        cash_before = list(Account.objects.order_by('pk').values())
        finance_before = list(Transaction.all_objects.order_by('pk').values())
        self.assertEqual(self.invoke()['status'], 'ready')
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        self.assertEqual(self.invoke(apply=True)['status'], 'seeded')
        rows = InvestmentScope.objects.filter(is_demo=True).order_by('owner_user_id')
        self.assertEqual(list(rows.values_list('owner_user_id', flat=True)), [881201, 881202])
        self.assertEqual([row.events.count() for row in rows], [400, 400])
        self.assertEqual(self.invoke(apply=True)['status'], 'already_seeded')
        self.assertEqual(InvestmentEvent.objects.filter(scope__is_demo=True).count(), 800)
        self.assertEqual(real_before, list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values()))
        self.assertEqual(cash_before, list(Account.objects.order_by('pk').values()))
        self.assertEqual(finance_before, list(Transaction.all_objects.order_by('pk').values()))

    def test_unconfirmed_wrong_digest_and_gate_on_never_write(self):
        with self.assertRaises(CommandError):
            self.invoke(apply=True, confirmation='not-approved')
        with self.assertRaises(CommandError):
            self.invoke(apply=True, sha='0' * 64)
        with self.settings(INVESTMENTS_CANARY_ENABLED=True), self.assertRaises(CommandError):
            self.invoke(apply=True)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())

    def test_revoked_partner_or_wrong_handle_does_not_seed_either(self):
        self.cohort[1]['handle'] = 'other_handle'
        with self.assertRaises(CommandError):
            self.invoke(apply=True)
        self.cohort[1]['handle'] = 'fixture_2'
        UserAuthSession.objects.filter(telegram_user_id=881202).update(revoked_at=timezone.now())
        with self.assertRaises(CommandError):
            self.invoke(apply=True)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())

    def test_mismatched_close_and_existing_scope_fail_closed(self):
        event = self.bundle['plans'][1]['events'][0]
        event['price'] = '101'
        with self.assertRaises(CommandError):
            self.invoke(apply=True)
        event['price'] = '100'
        existing = InvestmentScope.objects.create(owner_user_id=881202, is_demo=True)
        with self.assertRaises(CommandError):
            self.invoke(apply=True)
        self.assertEqual(list(InvestmentScope.objects.filter(is_demo=True)), [existing])

    def test_second_import_error_rolls_back_first_portfolio(self):
        from investments import services
        from investments.money import DomainError
        original = services.commit

        def fail_second(actor, *args, **kwargs):
            if actor == 881202:
                raise DomainError('fixture_failure', 'Simulated second import failure')
            return original(actor, *args, **kwargs)

        with patch.object(services, 'commit', side_effect=fail_second), self.assertRaises(CommandError):
            self.invoke(apply=True)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        self.assertFalse(InvestmentEvent.objects.exists())


@override_settings(INVESTMENTS_CANARY_ENABLED=False, INVESTMENTS_CANARY_TELEGRAM_IDS=(881201, 881202))
class ConcurrentProvisionDemoTests(ProvisioningFixture, TransactionTestCase):
    def setUp(self):
        if connection.vendor != 'postgresql':
            self.skipTest('Requires PostgreSQL row locks and independent connections')
        # Runtime finance tables are unmanaged and not cleared by Django flush.
        self.addCleanup(self.cleanup_finance_fixture)
        super().setUp()

    def cleanup_finance_fixture(self):
        actors = (881201, 881202)
        Transaction.all_objects.filter(tg_user_id__in=actors).delete()
        Account.objects.filter(tg_user_id__in=actors).delete()
        TelegramUser.objects.filter(pk__in=actors).delete()

    def test_overlapping_identical_applies_seed_the_pair_once(self):
        from investments import services

        wallet = Account.objects.get(tg_user_id=881201)
        Transaction.all_objects.create(tg_user_id=881201, account=wallet, date=date(2025, 1, 2),
                                       type='expense', amount='5', currency='USD', source='synthetic')
        real_before = list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values())
        cash_before = list(Account.objects.order_by('pk').values())
        finance_before = list(Transaction.all_objects.order_by('pk').values())
        digest = self.write_bundle()
        args = ['--bundle', str(self.bundle_path), '--sha256', digest, '--apply', '--confirm', digest]
        first_preparing, release_first = threading.Event(), threading.Event()
        pids, outcomes = Queue(), Queue()
        prepare = services.prepare

        def pause_first(actor, *args, **kwargs):
            if threading.current_thread() is first and actor == 881201:
                first_preparing.set()
                if not release_first.wait(25):
                    raise TimeoutError('Coordinator did not release the first import')
            return prepare(actor, *args, **kwargs)

        def worker():
            try:
                with connections['default'].cursor() as cursor:
                    cursor.execute('SET statement_timeout = 30000')
                    cursor.execute('SELECT pg_backend_pid()')
                    pids.put(cursor.fetchone()[0])
                output = StringIO()
                call_command('provision_investments_demo', *args, stdout=output)
                outcomes.put(json.loads(output.getvalue())['status'])
            except Exception as exc:
                outcomes.put(exc)
            finally:
                connections.close_all()

        first, retry = (threading.Thread(target=worker, daemon=True) for _ in range(2))
        with patch.object(services, 'prepare', side_effect=pause_first):
            first.start()
            try:
                first_pid = pids.get(timeout=10)
                self.assertTrue(first_preparing.wait(10), 'First apply did not reach the held transaction')
                retry.start()
                retry_pid = pids.get(timeout=5)
                self.assertNotEqual(first_pid, retry_pid)
                deadline = monotonic() + 8
                with connection.cursor() as cursor:
                    while monotonic() < deadline:
                        cursor.execute('SELECT pg_blocking_pids(%s)', [retry_pid])
                        if first_pid in cursor.fetchone()[0]:
                            break
                        sleep(.025)
                    else:
                        self.fail('Second apply never waited on the first PostgreSQL transaction')
            finally:
                release_first.set()
                for thread in (first, retry):
                    if thread.ident is not None:
                        thread.join(timeout=35)
            self.assertFalse(first.is_alive() or retry.is_alive(), 'Concurrent applies did not finish')

        self.assertCountEqual([outcomes.get_nowait(), outcomes.get_nowait()], ['seeded', 'already_seeded'])
        scopes = InvestmentScope.objects.filter(is_demo=True).order_by('owner_user_id')
        self.assertEqual(list(scopes.values_list('owner_user_id', flat=True)), [881201, 881202])
        for scope in scopes:
            self.assertEqual(scope.events.count(), 400)
            self.assertEqual(scope.receipts.count(), 1)
            self.assertEqual(scope.import_batches.count(), 1)
        self.assertEqual(real_before, list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values()))
        self.assertEqual(cash_before, list(Account.objects.order_by('pk').values()))
        self.assertEqual(finance_before, list(Transaction.all_objects.order_by('pk').values()))
