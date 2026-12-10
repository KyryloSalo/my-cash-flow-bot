"""State must not hydrate confirmed events twice."""
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from investments import models as m, services
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser

class StateReadBudgetTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def test_state_hydrates_events_once_without_changing_economics(self):
        user=TelegramUser.objects.create(tg_user_id=997301,lang='uk',base_currency='UAH')
        scope=m.InvestmentScope.objects.create(owner_user_id=user.pk)
        account=m.InvestmentAccount.objects.create(scope=scope,owner_user_id=user.pk,name='Synthetic',cash_mode='partial')
        event=m.InvestmentEvent.objects.create(scope=scope,owner_user_id=user.pk,account=account,
            kind='deposit',trade_date='2025-01-01',payload={'currency':'UAH','amount':'100'})
        with CaptureQueriesContext(connection) as queries:
            result=services.state(user.pk)
        event_reads=[q['sql'] for q in queries if q['sql'].lstrip().upper().startswith('SELECT')
            and 'FROM "investments_investmentevent"' in q['sql']]
        self.assertEqual([row['id'] for row in result['events']],[str(event.pk)])
        self.assertEqual(result['cash'][str(account.pk)]['UAH'],'100')
        self.assertEqual(len(event_reads),1,event_reads)
