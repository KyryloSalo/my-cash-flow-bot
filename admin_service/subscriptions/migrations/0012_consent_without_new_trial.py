from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("subscriptions", "0011_billingconsent_canary_owned_and_more")]
    operations = [
        migrations.RemoveConstraint(model_name="billingconsent", name="billing_consent_positive_terms"),
        migrations.AddConstraint(
            model_name="billingconsent",
            constraint=models.CheckConstraint(
                name="billing_consent_positive_terms",
                condition=(
                    models.Q(bind_amount_minor__gt=0)
                    & (models.Q(trial_days__gt=0)
                       | models.Q(trial_days=0, offer_id__in=("recovery_30d_199uah", "card_rebind")))
                    & models.Q(renewal_amount_minor__gt=0)
                    & models.Q(renewal_period_days__gt=0)
                ),
            ),
        ),
    ]
