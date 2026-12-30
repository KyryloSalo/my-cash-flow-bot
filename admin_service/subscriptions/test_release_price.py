"""Release contract for prospective billing and immutable historical consents."""
import uuid
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

from django.test import TestCase, override_settings
from django.utils import timezone

from common.test_helpers import ensure_telegram_user_table
from miniapp.funnel import FunnelValidationError
from subscriptions import billing
from subscriptions.models import BillingProfile, Payment, Subscription
from subscriptions.consent import (
    accept_billing_consent, build_server_consent_terms, get_billing_consent_for_user,
)
from users.models import TelegramUser


class ReleasePrice(TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        ensure_telegram_user_table()

    def test_next_payment_terms_and_stale_consent(self):
        user = TelegramUser.objects.create(tg_user_id=9239907, lang="uk", base_currency="UAH")
        with override_settings(MONO_RENEWAL_AMOUNT=49900, PWA_BILLING_TERMS_VERSION="2026-09"):
            old, _ = accept_billing_consent(user=user, acquisition=None, idempotency_key=str(uuid.uuid4()),
                                             trial_days=30, copy_locale="uk")
        with self.assertRaises(FunnelValidationError) as denied:
            get_billing_consent_for_user(consent_id=str(old.pk), user=user)
        self.assertEqual(denied.exception.code, "billing_terms_changed")
        old.refresh_from_db()
        self.assertEqual(old.renewal_amount_minor, 49900)
        self.assertEqual(old.terms_version, "2026-09")
        for days, offer in [(30, ""), (90, ""), (45, "partner_link:10")]:
            terms = build_server_consent_terms(trial_days=days, copy_locale="uk", partner_offer_id=offer)
            self.assertEqual(terms["trial_days"], days)
            self.assertEqual(terms["bind_amount_minor"], 100)
            self.assertEqual(terms["renewal_amount_minor"], 19900)
            self.assertEqual(terms["renewal_period_days"], 30)
            self.assertEqual(terms["renewal_anchor"], "disabled" if offer else "payment_success")
            self.assertEqual(terms["terms_version"], "2026-12-29")
            self.assertEqual(terms["offer_version"], "2")

    def test_recovery_and_rebinding_do_not_promise_another_trial(self):
        from subscriptions.consent import checkout_kind
        user = TelegramUser.objects.create(tg_user_id=9239908, lang="uk", base_currency="UAH")
        self.assertEqual(checkout_kind({"access_scope": "paywall", "billing_access_mode": "blocked",
                                        "subscription_status": "expired", "partner_trial": True}), "recovery")
        for kind, expected in (("recovery", 19900), ("rebind", 100)):
            consent, _ = accept_billing_consent(user=user, acquisition=None, idempotency_key=str(uuid.uuid4()),
                                                 trial_days=30, copy_locale="uk", checkout=kind)
            saved = get_billing_consent_for_user(consent_id=str(consent.pk), user=user)
            self.assertEqual(saved.trial_days, 0)
            self.assertEqual(saved.bind_amount_minor, expected)
            self.assertEqual(saved.renewal_amount_minor, 19900)

    @override_settings(TELEGRAM_BOT_TOKEN="")
    @patch("subscriptions.billing.charge_wallet_payment")
    def test_existing_paid_accounts_get_new_price_without_repricing_history(self, submit):
        now = timezone.now()
        for index, kind in enumerate((Payment.Kind.RENEWAL, Payment.Kind.RETRY)):
            user = TelegramUser.objects.create(tg_user_id=9239910 + index, lang="uk", base_currency="UAH")
            auto = kind == Payment.Kind.RENEWAL
            sub = Subscription.objects.create(
                user=user, status=Subscription.Status.ACTIVE if auto else Subscription.Status.EXPIRED,
                source=Subscription.Source.PAYMENT, provider="monobank", amount=Decimal("499"), currency="UAH",
                started_at=now - timedelta(days=31), expires_at=now - timedelta(minutes=1),
                next_charge_at=now - timedelta(minutes=1) if auto else None, auto_renew=auto)
            old = Payment.objects.create(user=user, provider="monobank", kind=Payment.Kind.RENEWAL,
                                         status=Payment.Status.PAID, amount=Decimal("499"), currency="UAH",
                                         provider_payment_id=f"previous-{kind}")
            BillingProfile.objects.create(user=user, provider="monobank", wallet_id=f"fixture-{kind}",
                                          card_token="fixture", status=BillingProfile.Status.ACTIVE,
                                          auto_renew_enabled=auto)
            submit.reset_mock()
            submit.return_value = {"invoiceId": f"next-{kind}", "status": "success",
                                   "modifiedDate": int(now.timestamp() * 1000)}
            if auto:
                self.assertEqual(billing.run_due_monobank_charges()["processed"], 1)
            else:
                billing.retry_monobank_charge(user_id=user.pk, intent_key="fixture-retry")
            submit.assert_called_once()
            self.assertEqual(submit.call_args.args[0]["amount"], 19900)
            new = Payment.objects.get(provider_payment_id=f"next-{kind}")
            self.assertEqual((new.kind, new.status, new.amount), (kind, Payment.Status.PAID, Decimal("199")))
            old.refresh_from_db()
            sub.refresh_from_db()
            self.assertEqual(old.amount, Decimal("499"))
            self.assertEqual(sub.auto_renew, auto)
            self.assertEqual(sub.next_charge_at is not None, auto)
            self.assertAlmostEqual((sub.expires_at - now).total_seconds(), 30 * 86400, delta=60)
