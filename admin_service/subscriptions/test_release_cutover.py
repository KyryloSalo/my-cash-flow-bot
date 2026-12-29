from decimal import Decimal
from io import StringIO

from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase, override_settings

from common.test_helpers import ensure_telegram_user_table
from subscriptions.models import Payment
from users.models import TelegramUser


@override_settings(DEBUG=False, INVESTMENTS_REAL_ENABLED=True, MONO_BIND_AMOUNT=100,
                   MONO_RENEWAL_AMOUNT=19900, MONO_RENEWAL_PERIOD_DAYS=30)
class PriceCutover(TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        ensure_telegram_user_table()

    def test_wrong_settings_stop_before_processing(self):
        for field, value in (("DEBUG", True), ("INVESTMENTS_REAL_ENABLED", False),
                             ("MONO_RENEWAL_AMOUNT", 49900), ("MONO_BIND_AMOUNT", 19900),
                             ("MONO_RENEWAL_PERIOD_DAYS", 31)):
            with self.subTest(field=field), override_settings(**{field: value}), self.assertRaises(CommandError):
                call_command("check_199_cutover")

    def test_no_mutation_of_old_invoices_or_historical_payments(self):
        user = TelegramUser.objects.create(tg_user_id=920014221, lang="uk", base_currency="UAH")
        old = Payment.objects.create(user=user, provider="monobank", kind=Payment.Kind.RENEWAL,
                                     amount=Decimal("499.00"), currency="UAH")
        for status, kind in ((Payment.Status.CREATED, Payment.Kind.LEGACY),
                             (Payment.Status.ACTION_REQUIRED, Payment.Kind.RETRY),
                             (Payment.Status.PENDING, Payment.Kind.RENEWAL),
                             (Payment.Status.PROCESSING, Payment.Kind.RETRY)):
            Payment.objects.filter(pk=old.pk).update(status=status, kind=kind)
            with self.assertRaisesRegex(CommandError, "1 unresolved") as error:
                call_command("check_199_cutover")
            self.assertNotIn(str(user.pk), str(error.exception))
            old.refresh_from_db()
            self.assertEqual((old.status, old.amount), (status, Decimal("499.00")))
        old.status = Payment.Status.PAID
        old.save(update_fields=["status"])
        for provider, amount, kind in (("canary", "499", "retry"), ("monobank", "1", "bind"),
                                       ("monobank", "199", "retry")):
            Payment.objects.create(user=user, provider=provider, amount=Decimal(amount), currency="UAH",
                                   status=Payment.Status.PENDING, kind=kind)
        out = StringIO()
        call_command("check_199_cutover", stdout=out)
        self.assertIn("unresolved previous-price payments 0", out.getvalue())
        self.assertNotIn(str(user.pk), out.getvalue())
        self.assertEqual(Payment.objects.count(), 4)
