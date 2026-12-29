"""Read-only checks before replacing the old 499 UAH release."""
from decimal import Decimal

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db.models import Q

from subscriptions.models import Payment


class Command(BaseCommand):
    help = "Check the 199 UAH cutover without changing payments or contacting Monobank."
    requires_system_checks = []

    def handle(self, *args, **options):
        if settings.DEBUG or not settings.INVESTMENTS_REAL_ENABLED:
            raise CommandError("Production investment access is not enabled.")
        if (settings.MONO_BIND_AMOUNT, settings.MONO_RENEWAL_AMOUNT,
                settings.MONO_RENEWAL_PERIOD_DAYS) != (100, 19900, 30):
            raise CommandError("The proposed billing schedule is not 1 / 199 UAH per 30 days.")
        # Unresolved older checkouts may still be reachable directly at the bank.
        # Do not mark these as failed, reissue them, or log any customer identifiers.
        opened = Payment.objects.filter(
            provider="monobank",
            status__in=(Payment.Status.CREATED, Payment.Status.PROCESSING,
                        Payment.Status.PENDING, Payment.Status.ACTION_REQUIRED),
        )
        obsolete = opened.filter(
            Q(amount=Decimal("499.00"), currency="UAH")
            | (Q(kind__in=(Payment.Kind.RENEWAL, Payment.Kind.RETRY))
               & ~Q(amount=Decimal("199.00"), currency="UAH"))
        ).count()
        if obsolete:
            raise CommandError(
                f"Cutover blocked by {obsolete} unresolved payments under previous terms. "
                "Reconcile with Monobank before retrying."
            )
        self.stdout.write("Cutover OK. Investments enabled, bind 1 UAH, renewal 199 UAH / 30 days, "
                          "unresolved previous-price payments 0.")
