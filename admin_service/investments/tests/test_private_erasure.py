"""Erasure of a private investment graph must not erase another space."""
from unittest.mock import patch
from datetime import timedelta
from django.db import connection
from django.test import TestCase, override_settings
from django.utils import timezone
from investments import models as m
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser


@override_settings(DEBUG=True, MINIAPP_DEV_TG_USER_ID=991061,
                   TELEGRAM_BOT_TOKEN="991061:synthetic-test-only")
class PrivateGraphErasureTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def graph(self, owner, family=None, namespace_owner=None, *, is_demo=False):
        s = m.InvestmentScope.objects.create(owner_user_id=namespace_owner or owner.pk, family_id=family, is_demo=is_demo)
        a = m.InvestmentAccount.objects.create(scope=s, owner_user_id=owner.pk, family_id=family,
            name="Synthetic broker", cash_mode="complete",
            opening_cash=[{"date":"2025-01-01","currency":"UAH","amount":"100"}])
        i = m.Instrument.objects.create(scope=s, owner_user_id=owner.pk, family_id=family,
            name="Synthetic stock", asset_type="stock", listings=[{"ticker":"SYNTH","currency":"UAH"}])
        m.InvestmentEvent.objects.create(scope=s, account=a, owner_user_id=owner.pk, family_id=family,
            kind="buy", trade_date="2025-01-02", payload={"instrument_id":str(i.pk),
            "currency":"UAH","quantity":"1","price":"10"})
        m.PriceSnapshot.objects.create(scope=s, instrument=i, owner_user_id=owner.pk,
            family_id=family, currency="UAH", price="12", price_date="2025-01-03")
        m.InvestmentProfile.objects.create(scope=s, owner_user_id=owner.pk, tax_year=2025,
            fields={"name":"Synthetic private profile","tax_id":"0000000000"})
        m.ImportBatch.objects.create(scope=s, actor_user_id=owner.pk,
            digest="d"*64, raw_source={"private_statement":"synthetic"})
        m.IdempotencyReceipt.objects.create(scope=s, actor_user_id=owner.pk,
            key="fixture", digest="d"*64, result={"private_profile":"synthetic"})
        m.InvestmentArtifact.objects.create(portfolio=s,owner_tg_user_id=owner.pk,family_id=family,
            filename="synthetic-private.bin",content_type="application/octet-stream",content=b"private fixture",
            expires_at=timezone.now()+timedelta(days=1),snapshot={"private_profile":"synthetic"},
            policy_version="synthetic")
        return s

    def records(self, scopes):
        names = ["InvestmentAccount","Instrument","InvestmentEvent","PriceSnapshot",
                 "InvestmentProfile","ImportBatch","IdempotencyReceipt"]
        result = {name:list(getattr(m,name).objects.filter(scope_id__in=scopes).order_by("pk").values())
                  for name in names}
        result["InvestmentArtifact"] = list(m.InvestmentArtifact.objects.filter(portfolio_id__in=scopes).order_by("pk").values())
        return result

    @patch("subscriptions.billing.delete_wallet_card")
    def test_confirmed_delete_erases_private_graph_preserving_foreign_spaces(self, provider):
        user = TelegramUser.objects.create(tg_user_id=991061, lang="uk", base_currency="UAH",
            onboarding_completed=True, onboarding_version=3)
        other = TelegramUser.objects.create(tg_user_id=991062, lang="uk", base_currency="UAH")
        mine = self.graph(user)
        my_demo = self.graph(user, is_demo=True)
        foreign = self.graph(other)
        foreign_demo = self.graph(other, is_demo=True)
        with connection.cursor() as c:
            c.execute("INSERT INTO families(id,name,owner_user_id,status,created_at,updated_at) VALUES(%s,%s,%s,'active',%s,%s)",
                      [991063,"Synthetic retained family",other.pk,timezone.now(),timezone.now()])
        shared = self.graph(other, 991063, namespace_owner=user.pk)
        before = self.records([foreign.pk, foreign_demo.pk, shared.pk])
        self.assertEqual(self.client.post("/app/api/auth/dev", {}, content_type="application/json").status_code,200)
        preflight = self.client.get("/app/api/account-deletion")
        self.assertEqual(preflight.status_code,200,preflight.content)
        result = self.client.post("/app/api/account-deletion/confirm", {
            "challenge":preflight.json()["challenge"],"confirmation_text":"ВИДАЛИТИ",
            "acknowledged":True}, content_type="application/json")
        self.assertEqual(result.status_code,200,result.content)
        self.assertFalse(TelegramUser.objects.filter(pk=user.pk).exists())
        self.assertFalse(m.InvestmentScope.objects.filter(pk__in=[mine.pk, my_demo.pk]).exists(),
                         "Deleted user retains private financial data and tax profiles")
        self.assertTrue(all(not rows for rows in self.records([mine.pk, my_demo.pk]).values()))
        self.assertEqual(self.records([foreign.pk, foreign_demo.pk, shared.pk]),before)
        self.assertEqual(m.InvestmentScope.objects.filter(pk__in=[foreign.pk, foreign_demo.pk, shared.pk]).count(),3)
        provider.assert_not_called()

    @patch("subscriptions.billing.delete_wallet_card")
    def test_inconsistent_foreign_owner_blocks_private_erasure_atomically(self, provider):
        user = TelegramUser.objects.create(tg_user_id=991061,lang="uk",base_currency="UAH",
            onboarding_completed=True,onboarding_version=3)
        other = TelegramUser.objects.create(tg_user_id=991062)
        scope = self.graph(user)
        self.assertEqual(self.client.post("/app/api/auth/dev",{},content_type="application/json").status_code,200)
        challenge = self.client.get("/app/api/account-deletion").json()["challenge"]
        foreign = m.InvestmentAccount.objects.create(scope=scope,owner_user_id=other.pk,
            name="Not the deleting person's property",cash_mode="incomplete")
        before = self.records([scope.pk])
        result = self.client.post("/app/api/account-deletion/confirm",{
            "challenge":challenge,"confirmation_text":"ВИДАЛИТИ","acknowledged":True},
            content_type="application/json")
        self.assertEqual(result.status_code,409,result.content)
        self.assertTrue(TelegramUser.objects.filter(pk=user.pk).exists())
        self.assertTrue(m.InvestmentAccount.objects.filter(pk=foreign.pk).exists())
        self.assertEqual(self.records([scope.pk]),before)
        provider.assert_not_called()

    def test_preflight_checks_each_private_ownership_column_without_mutation(self):
        user = TelegramUser.objects.create(tg_user_id=991061,lang="uk",base_currency="UAH",
            onboarding_completed=True,onboarding_version=3)
        other = TelegramUser.objects.create(tg_user_id=991062)
        scope = self.graph(user)
        self.assertEqual(self.client.post("/app/api/auth/dev",{},content_type="application/json").status_code,200)
        cases = [(m.InvestmentAccount,"owner_user_id"),(m.InvestmentEvent,"owner_user_id"),
                 (m.Instrument,"owner_user_id"),(m.PriceSnapshot,"owner_user_id"),
                 (m.InvestmentProfile,"owner_user_id"),(m.ImportBatch,"actor_user_id"),
                 (m.IdempotencyReceipt,"actor_user_id"),(m.InvestmentArtifact,"owner_tg_user_id")]
        for model, owner_field in cases:
            with self.subTest(model=model.__name__, field=owner_field):
                lookup = {"portfolio":scope} if model is m.InvestmentArtifact else {"scope":scope}
                row = model.objects.get(**lookup)
                target = model.objects.filter(pk=row.pk)
                target.update(**{owner_field:other.pk})
                try:
                    before = self.records([scope.pk])
                    response = self.client.get("/app/api/account-deletion")
                    self.assertEqual(response.status_code,409,response.content)
                    self.assertEqual(response.json()["error"]["code"],"investment_ownership_requires_review")
                    self.assertEqual(self.records([scope.pk]),before)
                    self.assertTrue(TelegramUser.objects.filter(pk=user.pk).exists())
                    print("INVESTMENT_ERASURE_OWNER_GUARD_PASS",model.__name__)
                finally:
                    target.update(**{owner_field:user.pk})
