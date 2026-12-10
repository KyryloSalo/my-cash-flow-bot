"""Real database/routes, synthetic identity and supplied test-only policy."""
import json
from decimal import Decimal
from io import BytesIO
from zipfile import ZipFile
from unittest.mock import patch
from django.test import RequestFactory, TestCase, override_settings
from common.test_helpers import ensure_telegram_user_table
from investments import services, views
from investments.models import InvestmentEvent, InvestmentArtifact
from investments.policies import get_policy
from users.models import TelegramUser


class InterestRouteTests(TestCase):
    def setUp(self):
        ensure_telegram_user_table()
        self.actor = TelegramUser.objects.create(tg_user_id=92497, first_name='Synthetic Interest')
        self.factory = RequestFactory()

    def post(self, view, payload):
        request = self.factory.post('/', data=json.dumps(payload), content_type='application/json')
        with patch.object(views, '_access', return_value=self.actor), patch.object(views, '_family_scope', return_value=None):
            response = view(request)
        self.assertEqual(response.status_code, 200, response.content)
        return json.loads(response.content)

    def confirm(self, command):
        draft = self.post(views.prepare, command)
        return self.post(views.commit, {'draft_token': draft['draft_token']})

    def test_canonical_json_interest_import_preserves_dates_refs_and_idempotency(self):
        self.confirm({'action':'account', 'data':{'name':'Import Broker', 'cash_mode':'incomplete'}})
        account = services.state(self.actor.pk)['accounts'][0]['id']
        event = dict(id='statement-interest-1', kind='interest', account_id='source-account',
            trade_date='2026-11-01', currency='USD', gross='25', withheld='3',
            withheld_date='2026-11-02', source_country='US', income_class='foreign_interest',
            source_document_id='synthetic-import-statement')
        rates = [dict(id=day, requested_date=day, effective_date=day, currency='USD',
                      value=value, source='synthetic-fixture')
                 for day,value in [('2026-11-01','40'), ('2026-11-02','41')]]
        command = {'action':'import', 'data':{'package':{'events':[event], 'rates':rates},
                   'account_map':{'source-account':account}, 'instrument_map':{}}}
        self.post(views.prepare, command)
        self.assertEqual(InvestmentEvent.objects.count(), 0)
        self.confirm(command)
        self.confirm(command)
        self.assertEqual(InvestmentEvent.objects.count(), 1)
        saved = InvestmentEvent.objects.get()
        row = services.tax_state(self.actor.pk)['replay']['events'][str(saved.pk)]
        self.assertEqual(Decimal(row['gross_uah']), Decimal('1000'))
        self.assertEqual(Decimal(row['withheld_uah']), Decimal('123'))
        self.assertEqual(row['source_document_id'], 'synthetic-import-statement')
        self.assertEqual(len(row['rate_snapshots']), 2)

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
    def test_interest_prepare_cancel_confirm_policy_gate_real_export(self):
        self.confirm({'action':'account', 'data':{'name':'Synthetic Broker', 'cash_mode':'incomplete'}})
        state = services.state(self.actor.pk)
        account = state['accounts'][0]['id']
        command = {'action':'event', 'data':dict(kind='interest', account_id=account,
            trade_date='2026-11-01', currency='UAH', gross='1000', withheld='150',
            source_country='US', income_class='foreign_interest', source_document_id='synthetic-statement')}
        before = InvestmentEvent.objects.count()
        abandoned = self.post(views.prepare, command)
        self.assertIn('draft_token', abandoned)
        self.assertEqual(InvestmentEvent.objects.count(), before)  # cancel is discard; no cancel route
        self.confirm(command)
        self.assertEqual(InvestmentEvent.objects.count(), before+1)
        event = InvestmentEvent.objects.get()
        self.assertEqual(event.payload['source_document_id'], 'synthetic-statement')
        data = services.tax_state(self.actor.pk)
        payload = dict(year=2026, profile={'name':'Synthetic Interest', 'tax_id':'1234567890', 'residency':'UA'},
            revision=data['revision'], source_revisions=data['source_revisions'], confirmed=True,
            declaration_evidence={'prior_loss':'0', 'prior_loss_confirmed':True,
                'domestic_pit':'0', 'domestic_levy':'0', 'domestic_withholding_confirmed':True,
                'other_income_confirmed':True, 'no_other_income':True, 'foreign_credit_confirmed':True},
            policy={'foreign_interest_policy':{'status':'verified-test','pit_rate':'0.09'}})
        blocked = self.post(views.tax_preview, payload)
        self.assertIsNone(blocked['calculation']['interest_pit'])
        self.assertIsNone(blocked['declaration_fields']['main']['R01010G6'])
        self.assertFalse(blocked['declaration_validation']['filing_ready'])
        # Server-side isolated fixture ONLY: no production activation and no payload override.
        policy = {**get_policy(2026), 'foreign_interest_policy':dict(status='verified-test',
            pit_rate='0.18', levy_rate='0.05', main_line='10.10', rule_id='synthetic-interest-route')}
        with patch.object(views, '_policy_for_request', return_value=policy):
            preview = self.post(views.tax_preview, payload)
            self.assertEqual(Decimal(preview['calculation']['interest_pit']), Decimal('180'))
            self.assertEqual(preview['declaration_fields']['main']['R01010G6'], '180.00')
            fields = preview['declaration_fields']['main']
            expected = {'R01010G3':'1000.00', 'R01010G6':'180.00', 'R01010G7':'50.00',
                'R010G3':'1000.00', 'R012G3':'1000.00', 'R010G6':'180.00',
                'R013G3':'180.00', 'R018G3':'0.00', 'R0201G3':'180.00', 'R0211G3':'50.00'}
            for key, value in expected.items():
                self.assertEqual(fields[key], value, key)
            self.assertFalse(preview['declaration_fields']['attach_f1'])
            self.post(views.report_create, payload)
        artifact = InvestmentArtifact.objects.latest('created_at')
        with patch.object(views, '_access', return_value=self.actor):
            download = views.artifact_download(self.factory.get('/'), artifact.pk)
        self.assertEqual(download.status_code, 200)
        with ZipFile(BytesIO(download.content)) as archive:
            metadata = json.loads(archive.read('metadata.json'))
            self.assertEqual(metadata['declaration_fields']['main']['R01010G3'], '1000.00')
            self.assertEqual(metadata['declaration_fields']['main']['R01010G6'], '180.00')
            self.assertFalse(metadata['declaration_validation']['filing_ready'])
            self.assertTrue(any(n.endswith('.pdf') for n in archive.namelist()))
            from investments.documents import _preliminary_financial_values
            mapped = _preliminary_financial_values(preview['calculation'], payload['declaration_evidence'])
            self.assertEqual(mapped['R01010G6'], '180.00')
            # Main rendered bytes are real, not a mocked renderer response.
            import pymupdf
            with pymupdf.open(stream=archive.read('preliminary-main-2026.pdf'), filetype='pdf') as pdf:
                self.assertGreater(len(pdf), 0)
                text = ''.join(page.get_text() for page in pdf)
                self.assertIn('180.00', text.replace(' ', '').replace('\u00a0', ''))
        self.assertEqual(InvestmentEvent.objects.count(), before+1)
