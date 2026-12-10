"""Old confirmation capabilities must not resurrect an erased identity/namespace."""
import json
from datetime import timedelta
from unittest.mock import patch
from django.test import TestCase, RequestFactory, override_settings
from investments import views
from investments.models import InvestmentAccount, InvestmentScope, IdempotencyReceipt
from investments.services import prepare, commit
from investments.money import DomainError
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser
from django.utils import timezone
from subscriptions.models import Subscription


class ScopeGenerationTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def test_prepared_command_cannot_write_to_a_recreated_scope(self):
        user = TelegramUser.objects.create(tg_user_id=991091, lang="uk", base_currency="UAH")
        draft = prepare(user.pk, {"action":"account", "data":{"name":"Old confirmation", "cash_mode":"incomplete"}})
        old = InvestmentScope.objects.get(owner_user_id=user.pk, family_id=None)
        old.delete()
        replacement = InvestmentScope.objects.create(owner_user_id=user.pk)
        with self.assertRaises(DomainError) as failure:
            commit(user.pk, draft, idempotency_key="old-confirmation")
        self.assertEqual(failure.exception.code, "scope_changed")
        self.assertFalse(InvestmentAccount.objects.filter(scope=replacement).exists())
        self.assertFalse(IdempotencyReceipt.objects.filter(scope=replacement).exists())
        self.assertEqual(InvestmentScope.objects.filter(owner_user_id=user.pk).count(),1)

    def test_stale_auth_object_cannot_confirm_after_identity_generation_changes(self):
        user = TelegramUser.objects.create(tg_user_id=991092, lang="uk", base_currency="UAH")
        factory = RequestFactory()
        command = {"action":"account","data":{"name":"Old identity consent","cash_mode":"incomplete"}}
        with patch.object(views,"_access",return_value=user), patch.object(views,"_family_scope",return_value=None):
            prepared = views.prepare(factory.post("/",json.dumps(command),content_type="application/json"))
            self.assertEqual(prepared.status_code,200,prepared.content)
            token = json.loads(prepared.content)["draft_token"]
            TelegramUser.objects.filter(pk=user.pk).update(created_at=user.created_at+timedelta(seconds=1))
            result = views.commit(factory.post("/",json.dumps({"draft_token":token}),content_type="application/json"))
            self.assertEqual(result.status_code,400,result.content)
            self.assertEqual(json.loads(result.content)["error"]["code"],"identity_changed")
        self.assertFalse(InvestmentAccount.objects.filter(owner_user_id=user.pk).exists())
        self.assertFalse(IdempotencyReceipt.objects.filter(actor_user_id=user.pk).exists())


@override_settings(INVESTMENTS_CANARY_ENABLED=True, INVESTMENTS_CANARY_TELEGRAM_IDS=[991094, 991096])
class PublicErasureLifetimeTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def identity(self):
        user = TelegramUser.objects.create(tg_user_id=991094, lang="uk", base_currency="UAH",
            onboarding_completed=True, onboarding_version=3)
        Subscription.objects.create(user=user, status="active", started_at=timezone.now(),
            expires_at=timezone.now()+timedelta(days=7), source="system")
        from django.conf import settings
        from django.contrib.sessions.middleware import SessionMiddleware
        from django.http import HttpResponse
        from miniapp.auth import BROWSER_AUTH_MODE, login_session
        request = RequestFactory().get("/app/")
        SessionMiddleware(lambda request: HttpResponse()).process_request(request)
        login_session(request, user, auth_mode=BROWSER_AUTH_MODE)
        request.session.save()
        self.client.cookies[settings.SESSION_COOKIE_NAME] = request.session.session_key
        InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
        return user

    @patch("subscriptions.billing.delete_wallet_card")
    def test_erased_and_registered_identity_cannot_replay_old_capability(self, provider):
        old = self.identity()
        response = self.client.post("/app/api/investments/prepare/", {
            "action":"account","data":{"name":"Old pending consent","cash_mode":"incomplete"}},
            content_type="application/json")
        self.assertEqual(response.status_code,200,response.content)
        token = response.json()["draft_token"]
        challenge = self.client.get("/app/api/account-deletion").json()["challenge"]
        deleted = self.client.post("/app/api/account-deletion/confirm", {
            "challenge":challenge,"confirmation_text":"ВИДАЛИТИ","acknowledged":True},
            content_type="application/json")
        self.assertEqual(deleted.status_code,200,deleted.content)
        self.assertFalse(TelegramUser.objects.filter(pk=991094).exists())
        self.assertFalse(InvestmentScope.objects.filter(owner_user_id=991094).exists())
        fresh = self.identity()
        self.assertNotEqual(old.created_at,fresh.created_at)
        result = self.client.post("/app/api/investments/commit/", {"draft_token":token},content_type="application/json")
        self.assertEqual(result.status_code,400,result.content)
        self.assertEqual(result.json()["error"]["code"],"identity_changed")
        self.assertFalse(InvestmentAccount.objects.filter(owner_user_id=991094).exists())
        self.assertFalse(IdempotencyReceipt.objects.filter(actor_user_id=991094).exists())
        self.assertEqual(InvestmentScope.objects.filter(owner_user_id=991094, is_demo=True).count(), 1)
        provider.assert_not_called()

    def internal_request(self, method, handler, payload=None):
        request = getattr(RequestFactory(), method)("/", payload or {}, content_type="application/json")
        request.session = self.client.session
        response = handler(request)
        response.json = lambda: json.loads(response.content)
        return response

    def test_removed_member_cannot_reuse_shared_state_or_confirmation(self):
        from django.db import connection
        from investments.services import state
        user = self.identity()
        owner = TelegramUser.objects.create(tg_user_id=991096,lang="uk",base_currency="UAH")
        Subscription.objects.create(user=owner,status="active",started_at=timezone.now(),
            expires_at=timezone.now()+timedelta(days=7),source="system")
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',%s,%s)",
                [991095,"Synthetic shared",owner.pk,timezone.now(),timezone.now()])
            for actor,role in ((owner,"owner"),(user,"member")):
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,created_at,updated_at) VALUES (%s,%s,%s,%s,%s,%s)",
                    [991095,actor.pk,role,"active",timezone.now(),timezone.now()])
        command={"action":"account","data":{"name":"Shared owner account","cash_mode":"incomplete"}}
        commit(owner.pk,prepare(owner.pk,command,family_id=991095),
            idempotency_key="revocation-owner-account",family_id=991095)
        old = self.internal_request("get", views.state)
        self.assertEqual(old.status_code,200,old.content)
        self.assertEqual(old.json()["scope"]["type"],"family")
        self.assertEqual(len(old.json()["accounts"]),1)
        pending = self.internal_request("post", views.prepare, {
            "action":"account","data":{"name":"Stale shared consent","cash_mode":"incomplete"}})
        self.assertEqual(pending.status_code,200,pending.content)
        token = pending.json()["draft_token"]
        before=state(owner.pk,family_id=991095)
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM family_members WHERE family_id=%s AND user_id=%s",[991095,user.pk])
        denied = self.internal_request("get", views.state, {"family_id":991095,"scope":"family"})
        self.assertEqual(denied.status_code,200,denied.content)
        self.assertEqual(denied.json()["scope"],{"type":"personal","family_id":None})
        self.assertEqual(denied.json()["accounts"],[])
        result = self.internal_request("post", views.commit, {"draft_token":token})
        self.assertEqual(result.status_code,400,result.content)
        self.assertEqual(result.json()["error"]["code"],"scope_changed")
        self.assertEqual(state(owner.pk,family_id=991095),before)
