"""Disposable-DB scope regressions. Market transport alone is replaced."""
import json
from unittest.mock import patch
from django.test import TestCase, RequestFactory
from django.db import connection
from django.utils import timezone
from investments import services, views
from investments.chart_trades import chart_trades
from investments.models import InvestmentScope,InvestmentAccount,Instrument,InvestmentEvent
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser

class ChartAuthorizationTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        self.actor=TelegramUser.objects.create(tg_user_id=93501,first_name='Chart fixture')
        TelegramUser.objects.create(tg_user_id=93502)
        self.factory=RequestFactory()

    def fixture(self,owner,count=1,family=None):
        scope=InvestmentScope.objects.create(owner_user_id=owner,family_id=family)
        account=InvestmentAccount.objects.create(scope=scope,owner_user_id=owner,family_id=family,name='Fixture',cash_mode='incomplete')
        instrument=Instrument.objects.create(scope=scope,owner_user_id=owner,family_id=family,name='Fixture',asset_type='stock')
        InvestmentEvent.objects.bulk_create([InvestmentEvent(scope=scope,account=account,owner_user_id=owner,family_id=family,kind='buy',trade_date='2026-01-01',sequence=i,payload=dict(instrument_id=str(instrument.pk),currency='USD',quantity='1',price='2',fees=[])) for i in range(count)])
        return account,instrument

    def request_state(self,query,resolved_family=None):
        def market(source):
            return {**source,'chart_trades':chart_trades(source)}
        with patch.object(views,'_access',return_value=self.actor),patch.object(views,'_family_scope',return_value=resolved_family),patch.object(services,'market_valuations',side_effect=market):
            return views.state(self.factory.get('/',query))

    def test_500_authorized_rows_cannot_be_widened_by_client_identifiers(self):
        account,instrument=self.fixture(self.actor.pk,500)
        foreign,foreign_instrument=self.fixture(93502,1)
        response=self.request_state(dict(page=1,year='2025',search='not matching',family_id='991',user_id='93502',instrument_id=str(foreign_instrument.pk)))
        self.assertEqual(response.status_code,200)
        body=json.loads(response.content)
        self.assertEqual(body['events'],[])
        self.assertEqual(len(body['chart_trades']),500)
        self.assertEqual({e['account_id'] for e in body['chart_trades']},{str(account.pk)})
        self.assertEqual({e['instrument_id'] for e in body['chart_trades']},{str(instrument.pk)})
        forged=json.loads(self.request_state(dict(page=1,account_id=str(foreign.pk))).content)
        self.assertEqual(forged['chart_trades'],[])
        self.assertEqual(InvestmentEvent.objects.count(),501)

    def test_personal_markers_never_include_family_scope_and_nonmember_is_rejected(self):
        account,_=self.fixture(self.actor.pk,1)
        now=timezone.now()
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',%s,%s)",[991,'Synthetic chart family',93502,now,now])
            cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at) VALUES (%s,%s,'owner','active',%s,%s,%s)",[991,93502,now,now,now])
        self.fixture(93502,1,family=991)
        body=json.loads(self.request_state(dict(page=1,family_id='991')).content)
        self.assertEqual({e['account_id'] for e in body['chart_trades']},{str(account.pk)})
        denied=self.request_state(dict(page=1),resolved_family=991)
        self.assertEqual(denied.status_code,400)
        self.assertEqual(json.loads(denied.content)['error']['code'],'forbidden')
