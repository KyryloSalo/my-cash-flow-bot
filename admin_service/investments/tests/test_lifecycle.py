"""Confirmed user deletion must remove owner-private investment exports."""
from datetime import timedelta
from unittest.mock import patch
from django.test import TestCase, override_settings
from django.utils import timezone
from investments.models import InvestmentArtifact, InvestmentReportJob
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser


@override_settings(DEBUG=True, MINIAPP_DEV_TG_USER_ID=991061,
                   TELEGRAM_BOT_TOKEN="991061:synthetic-test-only")
class PrivateArtifactDeletionTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    @patch("subscriptions.billing.delete_wallet_card")
    def test_confirmed_user_deletion_removes_own_private_exports(self, provider):
        user = TelegramUser.objects.create(tg_user_id=991061, first_name="Synthetic",
            lang="uk", base_currency="UAH", onboarding_completed=True,
            onboarding_version=3, created_at=timezone.now(), last_seen_at=timezone.now())
        other = TelegramUser.objects.create(tg_user_id=991062, first_name="Other",
            lang="uk", base_currency="UAH", created_at=timezone.now())
        def artifact(owner):
            return InvestmentArtifact.objects.create(owner_tg_user_id=owner.pk,
                filename="synthetic-export.bin", content_type="application/octet-stream",
                content=b"synthetic private export", snapshot={}, private=True,
                policy_version="synthetic", expires_at=timezone.now()+timedelta(days=1))
        mine, theirs = artifact(user), artifact(other)
        for owner in (user, other):
            InvestmentReportJob.objects.create(owner_tg_user_id=owner.pk, actor_created_at=owner.created_at,
                request_key="synthetic-privacy", digest="synthetic", payload={},
                expires_at=timezone.now()+timedelta(days=1))
        login = self.client.post("/app/api/auth/dev", data={}, content_type="application/json")
        self.assertEqual(login.status_code, 200)
        preflight = self.client.get("/app/api/account-deletion")
        self.assertEqual(preflight.status_code, 200, preflight.content)
        result = self.client.post("/app/api/account-deletion/confirm", data={
            "challenge": preflight.json()["challenge"], "confirmation_text": "ВИДАЛИТИ",
            "acknowledged": True}, content_type="application/json")
        self.assertEqual(result.status_code, 200, result.content)
        self.assertFalse(TelegramUser.objects.filter(pk=user.pk).exists())
        provider.assert_not_called()
        self.assertFalse(InvestmentArtifact.objects.filter(pk=mine.pk).exists(),
                         "Deleted user's private investment export remains stored")
        self.assertTrue(InvestmentArtifact.objects.filter(pk=theirs.pk).exists())
        self.assertFalse(InvestmentReportJob.objects.filter(owner_tg_user_id=user.pk).exists())
        self.assertTrue(InvestmentReportJob.objects.filter(owner_tg_user_id=other.pk).exists())