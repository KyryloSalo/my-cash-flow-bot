from decimal import Decimal
from django.test import TestCase
from dashboard.models import AIUsage, ActivityDay
from users.models import TelegramUser


class AIUsageTests(TestCase):
    def test_family_tariff_follows_actual_access_at_parse_time(self):
        import json
        from datetime import timedelta
        from unittest.mock import patch
        from django.core.files.uploadedfile import SimpleUploadedFile
        from django.db import connection
        from django.test import RequestFactory
        from django.utils import timezone
        from common.test_helpers import ensure_runtime_finance_tables
        from dashboard.activity import ai_report
        from miniapp import services, views
        from miniapp.tests_unit import FakeSession
        from subscriptions.models import Subscription

        ensure_runtime_finance_tables()
        now = timezone.now()
        owner = TelegramUser.objects.create(tg_user_id=889931)
        member = TelegramUser.objects.create(tg_user_id=889932)
        sponsor = Subscription.objects.create(user=owner, plan='family_plus', status='active',
                                              source='payment', expires_at=now + timedelta(days=5))
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (name,owner_user_id,status,created_at,updated_at) "
                           "VALUES ('Demo',%s,'active',%s,%s) RETURNING id", [owner.pk, now, now])
            family_id, = cursor.fetchone()
            for person, role in ((owner, 'owner'), (member, 'member')):
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at) "
                               "VALUES (%s,%s,%s,'active',%s,%s,%s)", [family_id, person.pk, role, now, now, now])

        def parse_channel(channel, tariff):
            factory = RequestFactory()
            result = {'_ai_usage': {'provider': 'local', 'cost': '0.002'}}
            if channel == 'text':
                request = factory.post('/app/api/ai-text/parse', {'text': 'demo'}, content_type='application/json')
                endpoint = views.ai_text_parse
            elif channel == 'voice':
                request = factory.post('/app/api/ai-voice/parse', {'audio': SimpleUploadedFile('demo.ogg', b'OggSdemo')})
                result.update(parsed={}, transcript='demo')
                endpoint = views.ai_voice_parse
            else:
                request = factory.post('/app/api/ai-image/parse', {
                    'image': SimpleUploadedFile('demo.png', b'\x89PNG\r\n\x1a\ndemo')})
                endpoint = views.ai_image_parse
            request.session = FakeSession()
            with (
                patch.object(views, '_get_session_user_or_response', return_value=member),
                patch.object(views, '_recognition_capture'), patch.object(views, '_recognition_update'),
                patch.object(views, 'request_ai_text_parse', return_value=result),
                patch.object(views, 'request_ai_voice_parse', return_value=result),
                patch.object(views, 'request_ai_image_parse', return_value=result),
                patch.object(views, 'guard_ai_text_intent', side_effect=lambda p, t: p),
                patch.object(views, 'build_ai_text_suggestion', return_value={'mode': 'transaction'}),
                patch.object(views, 'build_ai_image_catalog', return_value={}),
                patch.object(views, 'build_ai_image_suggestion', return_value={'mode': 'redirect'}),
                patch('dashboard.ai_usage.active_tariff') as fallback,
            ):
                response = endpoint(request)
            fallback.assert_not_called()
            self.assertEqual(response.status_code, 200)
            self.assertNotIn(b'family_plus', response.content)
            self.assertNotIn(b'_ai_usage', response.content)
            usage = AIUsage.objects.get(event_key=json.loads(response.content)['recognition_attempt_id'])
            self.assertEqual((usage.channel, usage.tariff, usage.parsed), (channel, tariff, True))

        channels = ('text', 'voice', 'photo')

        def parse(scope, tariff):
            access = services.resolve_access(member)
            self.assertEqual(access['access_scope'], scope)
            self.assertNotIn('family_plus', json.dumps(access))
            for channel in channels:
                with self.subTest(channel=channel, scope=scope):
                    parse_channel(channel, tariff)

        with self.subTest(personal=False):
            parse('family_full', 'family_plus')
        Subscription.objects.create(user=member, plan='solo', status='active', source='payment',
                                    expires_at=now + timedelta(days=2))
        with self.subTest(personal=True):
            parse('family_full', 'family_plus')
        sponsor.expires_at = now - timedelta(days=1)
        sponsor.save(update_fields=['expires_at'])
        parse('personal_full', 'solo')
        report = ai_report(end=timezone.now()+timedelta(seconds=1))
        self.assertCountEqual([(r['channel'], r['tariff'], r['calls'], r['cost']) for r in report],
                              [(channel, 'family_plus', 2, Decimal('0.004')) for channel in channels] +
                              [(channel, 'solo', 1, Decimal('0.002')) for channel in channels])

    def test_endpoint_text_records_active_tariff_and_terminal_failure(self):
        import json
        from unittest.mock import patch
        from django.test import RequestFactory
        from django.utils import timezone
        from datetime import timedelta
        from subscriptions.models import Subscription
        from miniapp import views
        user = TelegramUser.objects.create(tg_user_id=889922)
        Subscription.objects.create(user=user, plan='solo', status='active', started_at=timezone.now(), expires_at=timezone.now()+timedelta(days=1))
        request = RequestFactory().post('/app/api/ai-text/parse', data=json.dumps({'text':'PRIVATE'}), content_type='application/json')
        request.session = {}
        with patch.object(views, '_authorized_write_user_or_blocked', return_value=(user, {})), patch.object(views, '_recognition_capture'), patch.object(views, '_recognition_update'), patch.object(views, 'request_ai_text_parse', return_value={'_ai_usage':{'provider':'local'}, 'intent':'expense'}), patch.object(views, 'guard_ai_text_intent', side_effect=lambda p,t:p), patch.object(views, 'build_ai_text_suggestion', return_value={'mode':'transaction'}):
            self.assertEqual(views.ai_text_parse(request).status_code, 200)
        row = AIUsage.objects.get()
        self.assertEqual(row.tariff, 'solo')
        self.assertEqual(row.provider, 'local')
        self.assertEqual(ActivityDay.objects.get(user=user, feature='text').successes, 1)

    def test_reconcile_is_atomic_idempotent_and_does_not_erase_unknowns(self):
        from dashboard.ai_usage import observe_parse
        from dashboard.ai_reconcile import reconcile_receipts
        user = TelegramUser.objects.create(tg_user_id=889923)
        observe_parse(user, channel='photo', event_key='receipt-1', call=lambda:{'_ai_usage':{'provider':'openai'}})
        receipt = {'event_key':'receipt-1', 'provider':'openai', 'currency':'USD', 'provider_cost':'0.002', 'input_tokens':32}
        self.assertEqual(reconcile_receipts([receipt]), 1)
        self.assertEqual(reconcile_receipts([receipt]), 0)
        row = AIUsage.objects.get(event_key='receipt-1')
        self.assertEqual(row.provider_cost, Decimal('0.002'))
        self.assertIsNone(row.cost)
        self.assertIsNone(row.output_tokens)
        with self.assertRaises(ValueError):
            reconcile_receipts([dict(receipt, provider_cost='0.003')])
        with self.assertRaises(ValueError):
            reconcile_receipts([dict(receipt, transcript='PRIVATE')])
        with self.assertRaises(ValueError):
            reconcile_receipts([dict(receipt, event_key='missing')])
        row.refresh_from_db()
        self.assertEqual(row.provider_cost, Decimal('0.002'))

    def test_internal_client_failure_retains_usage(self):
        import io, json
        from urllib.error import HTTPError
        from unittest.mock import patch
        from django.test import override_settings
        from miniapp.ai_voice_client import request_ai_voice_parse, MiniAppAiVoiceError
        headers = {'X-AI-Usage':json.dumps({'provider':'openai','input_tokens':7,'output_tokens':0})}
        error = HTTPError('http://offline',503,'offline',headers,io.BytesIO(b'{}'))
        with override_settings(BILLING_INTERNAL_TOKEN='synthetic', MINIAPP_BOT_INTERNAL_BASE_URL='http://offline'), patch('miniapp.ai_voice_client.urlopen',side_effect=error):
            with self.assertRaises(MiniAppAiVoiceError) as raised:
                request_ai_voice_parse(audio_bytes=b'fake', mime_type='audio/ogg', default_currency='UAH')
        self.assertEqual(raised.exception.ai_usage, {'provider':'openai','input_tokens':7,'output_tokens':0})

    def test_reconcile_command_dry_run_and_apply(self):
        import io, json, tempfile
        from pathlib import Path
        from django.core.management import call_command
        from dashboard.ai_usage import observe_parse
        user = TelegramUser.objects.create(tg_user_id=889924)
        observe_parse(user, channel='voice', event_key='cmd-1', call=lambda:{'_ai_usage':{'provider':'openai'}})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'receipts.json'
            path.write_text(json.dumps([{'event_key':'cmd-1','provider':'openai','currency':'USD','provider_cost':'0.001'}]))
            call_command('reconcile_ai_usage', str(path), stdout=io.StringIO())
            self.assertIsNone(AIUsage.objects.get(event_key='cmd-1').provider_cost)
            call_command('reconcile_ai_usage', str(path), apply=True, stdout=io.StringIO())
            self.assertEqual(AIUsage.objects.get(event_key='cmd-1').provider_cost, Decimal('0.001'))

    def test_endpoint_matrix_records_failure_outcomes_and_strips_private_metadata(self):
        import json
        from contextlib import ExitStack
        from unittest.mock import patch
        from django.test import RequestFactory
        from django.core.files.uploadedfile import SimpleUploadedFile
        from miniapp import views
        from miniapp.tests_unit import FakeSession
        user = TelegramUser.objects.create(tg_user_id=889925)
        for channel, name, error_cls in [('text','text',views.MiniAppAiTextError),('voice','voice',views.MiniAppAiVoiceError),('photo','image',views.MiniAppAiImageError)]:
            for outcome in ('success','provider_failure','invalid_suggestion'):
                with self.subTest(channel=channel,outcome=outcome):
                    request = RequestFactory().post('/offline', data=json.dumps({'text':'PRIVATE'}), content_type='application/json') if name=='text' else RequestFactory().post('/offline',data={('audio' if name=='voice' else 'image'):SimpleUploadedFile('synthetic',b'PRIVATE')})
                    request.session = FakeSession()
                    parsed = {'mode':'single_tx','intent':'expense','_ai_usage':{'provider':'openai','input_tokens':9,'output_tokens':0}}
                    result = {'transcript':'PRIVATE','parsed':{},'_ai_usage':parsed['_ai_usage']} if name=='voice' else parsed
                    error = error_cls('Synthetic unavailable')
                    error.ai_usage = {'provider':'openai','input_tokens':8}
                    with ExitStack() as stack:
                        def mocked(attr, **kwargs):
                            return stack.enter_context(patch.object(views, attr, **kwargs))
                        mocked('_authorized_write_user_or_blocked',return_value=(user,{}))
                        mocked('_recognition_capture')
                        mocked('_recognition_update')
                        mocked('request_ai_'+name+'_parse', **({'side_effect':error} if outcome=='provider_failure' else {'return_value':result}))
                        mocked('guard_ai_text_intent',side_effect=lambda p,t:p)
                        if name=='voice':
                            mocked('detect_ai_voice_mime',return_value='audio/ogg')
                        if name=='image':
                            mocked('detect_ai_image_mime',return_value='image/png')
                            mocked('normalize_ai_image_upload',return_value=(b'PRIVATE','image/png'))
                            mocked('build_ai_image_catalog',return_value={})
                        mocked('build_ai_image_suggestion' if name=='image' else 'build_ai_text_suggestion', **({'side_effect':views.MiniAppTransactionError('invalid','Synthetic invalid')} if outcome=='invalid_suggestion' else {'return_value':{'mode':'redirect'}}))
                        response = getattr(views,'ai_'+name+'_parse')(request)
                    self.assertEqual(response.status_code, 503 if outcome=='provider_failure' else (400 if outcome=='invalid_suggestion' else 200))
                    self.assertNotIn('_ai_usage',response.content.decode())
                    row = AIUsage.objects.order_by('-pk').first()
                    self.assertEqual(row.channel,channel)
                    self.assertEqual((row.parsed, row.corrected, row.confirmed), (outcome == 'success', False, False))
                    self.assertEqual(row.input_tokens,8 if outcome=='provider_failure' else 9)
                    self.assertIsNone(row.cost)
            activity = ActivityDay.objects.get(user=user,feature=channel)
            self.assertEqual((activity.successes,activity.failures),(1,2))

    def test_unrecognized_result_is_not_a_successful_parse(self):
        import json
        from unittest.mock import patch
        from django.test import RequestFactory
        from miniapp import views
        user = TelegramUser.objects.create(tg_user_id=889926)
        request = RequestFactory().post('/offline',data=json.dumps({'text':'PRIVATE'}),content_type='application/json')
        with patch.object(views,'_authorized_write_user_or_blocked',return_value=(user,{})), patch.object(views,'_recognition_capture'), patch.object(views,'_recognition_update'), patch.object(views,'request_ai_text_parse',return_value={}), patch.object(views,'guard_ai_text_intent',side_effect=lambda p,t:p), patch.object(views,'build_ai_text_suggestion',return_value={'mode':'unrecognized'}):
            self.assertEqual(views.ai_text_parse(request).status_code,200)
        row=ActivityDay.objects.get(user=user,feature='text')
        self.assertEqual((row.successes,row.failures),(0,1))

    def test_receipt_request_ids_match_without_storing_identifiers(self):
        import hashlib, json
        from dashboard.ai_usage import observe_parse
        from dashboard.ai_reconcile import reconcile_receipts
        key = 'openai:'+hashlib.sha256(json.dumps(['req_synthetic'],separators=(',',':')).encode()).hexdigest()
        user = TelegramUser.objects.create(tg_user_id=889927)
        observe_parse(user,channel='voice',event_key='local-attempt',call=lambda:{'_ai_usage':{'provider':'openai','receipt_key':key}})
        self.assertEqual(AIUsage.objects.get().event_key,key)
        self.assertEqual(reconcile_receipts([{'request_ids':['req_synthetic'],'provider':'openai','currency':'USD','provider_cost':'0.01'}]),1)
        self.assertFalse(AIUsage.objects.filter(event_key__contains='req_synthetic').exists())

    def test_real_result_records_usage_and_failure_without_content(self):
        from dashboard.ai_usage import observe_parse
        user = TelegramUser.objects.create(tg_user_id=889921)
        result = observe_parse(user, channel='voice', event_key='offline-voice', call=lambda: {
            'transcript': 'PRIVATE', '_ai_usage': {'provider': 'openai', 'input_tokens': 12, 'output_tokens': 3, 'cost': '0.0012'}})
        self.assertEqual(result['transcript'], 'PRIVATE')
        self.assertNotIn('_ai_usage', result)
        row = AIUsage.objects.get(event_key='offline-voice')
        self.assertEqual(row.provider, 'openai')
        self.assertEqual(row.input_tokens, 12)
        self.assertEqual(row.cost, Decimal('0.0012'))
        self.assertIsNone(row.provider_cost)
        with self.assertRaises(RuntimeError):
            observe_parse(user, channel='photo', event_key='offline-fail', call=lambda: (_ for _ in ()).throw(RuntimeError('PRIVATE')))
        self.assertEqual(ActivityDay.objects.get(user=user, feature='photo').failures, 1)
        self.assertIsNone(AIUsage.objects.get(event_key='offline-fail').cost)
