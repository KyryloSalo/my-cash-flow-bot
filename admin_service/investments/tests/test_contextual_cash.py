from django.test import TestCase
from investments.engine import replay
from investments.models import InvestmentScope, InvestmentAccount, Instrument, InvestmentEvent
from investments.services import prepare, commit
from investments.money import DomainError


class ContextualCashTests(TestCase):
    def setUp(self):
        self.scope = InvestmentScope.objects.create(owner_user_id=991)
        self.account = InvestmentAccount.objects.create(scope=self.scope, owner_user_id=991, name='Broker', cash_mode='complete', opening_cash=[{'date':'2025-01-01','currency':'USD','amount':'100','sequence':7}])
        self.instrument = Instrument.objects.create(scope=self.scope, owner_user_id=991, name='Stock', asset_type='stock')

    def command(self, kind='buy', **data):
        return {'action':'event', 'append_in_day':True, 'data':{'account_id':str(self.account.pk), 'kind':kind, 'trade_date':'2025-01-01', 'currency':'USD', **({'instrument_id':str(self.instrument.pk),'quantity':'1','price':'20'} if kind in {'buy','sell'} else {'amount':'50','source_account_id':None}), **data}}

    def test_append_includes_opening_cash_and_captures_event_not_journal_end(self):
        InvestmentEvent.objects.create(scope=self.scope, account=self.account, owner_user_id=991, kind='deposit', trade_date='2025-02-01', payload={'currency':'USD','amount':'500'})
        draft = prepare(991, self.command(fees=[{'currency':'USD','amount':'0.25','category':'broker'}]), compact=True)
        self.assertEqual(draft['command']['data']['sequence'], 8)
        self.assertEqual(draft['preview']['replay']['events']['preview']['cash_at_event'], {'USD':{'before':'100','after':'79.75'}})
        self.assertEqual(draft['preview']['cash'][str(self.account.pk)]['USD'], '579.75')

    def test_append_exceeds_known_fee_paid_date_sequence(self):
        InvestmentEvent.objects.create(scope=self.scope, account=self.account, owner_user_id=991, kind='deposit', trade_date='2024-12-31', sequence=0, payload={'currency':'USD','amount':'10','fees':[{'currency':'USD','amount':'1','paid_date':'2025-01-01','sequence':99}]})
        draft = prepare(991, self.command(), compact=True)
        self.assertEqual(draft['command']['data']['sequence'], 100)

    def test_stale_draft_is_rejected_under_revision_check(self):
        draft = prepare(991, self.command(), compact=True)
        commit(991, prepare(991, self.command('deposit'), compact=True), key='other', compact=True)
        with self.assertRaises(DomainError) as caught:
            commit(991, draft, key='stale', compact=True)
        self.assertEqual(caught.exception.code, 'revision_conflict')

    def test_external_usdt_deposit(self):
        draft = prepare(991, self.command('deposit', currency='USDT', source_currency='USDT'), compact=True)
        self.assertEqual(draft['preview']['replay']['events']['preview']['cash_at_event']['USDT'], {'before':'0','after':'50'})

    def test_partial_cash_is_not_verified(self):
        self.account.cash_mode = 'incomplete'
        self.account.save()
        draft = prepare(991, self.command(), compact=True)
        self.assertNotIn('cash_at_event', draft['preview']['replay']['events']['preview'])

    def test_existing_unsequenced_cash_is_not_guessed(self):
        InvestmentEvent.objects.create(scope=self.scope, account=self.account, owner_user_id=991, kind='deposit', trade_date='2025-01-01', payload={'currency':'USD','amount':'50'})
        with self.assertRaises(DomainError) as caught:
            prepare(991, self.command(), compact=True)
        self.assertEqual(caught.exception.code, 'ambiguous_order')

    def test_opt_in_rejects_unsupported_commands(self):
        for command in [self.command('withdrawal'), {**self.command(), 'event_id':'preview'}, {**self.command(), 'delete':True}, {**self.command(), 'append_in_day':1}, {'action':'account','append_in_day':True,'data':{'name':'B'}}]:
            with self.subTest(command=command), self.assertRaises(DomainError) as caught:
                prepare(991, command, compact=True)
            self.assertEqual(caught.exception.code, 'invalid_append_in_day')

    def test_sell_captures_proceeds_and_fee(self):
        commit(991, prepare(991, self.command(), compact=True), key='buy', compact=True)
        draft = prepare(991, self.command('sell', price='30', fees=[{'currency':'USD','amount':'1','category':'broker'}]), compact=True)
        self.assertEqual(draft['preview']['replay']['events']['preview']['cash_at_event']['USD'], {'before':'80','after':'109'})

    def test_confirmed_same_day_deposit_then_buy_and_deficit_rejected(self):
        draft = prepare(991, self.command('deposit'), compact=True)
        commit(991, draft, key='deposit', compact=True)
        buy = prepare(991, self.command(price='120'), compact=True)
        self.assertEqual(buy['command']['data']['sequence'], 9)
        self.assertEqual(buy['preview']['replay']['events']['preview']['cash_at_event']['USD'], {'before':'150','after':'30'})
        commit(991, buy, key='buy', compact=True)
        with self.assertRaises(DomainError) as caught:
            prepare(991, self.command(price='31'), compact=True)
        self.assertEqual(caught.exception.code, 'insufficient_cash')
