"""Separate test portfolios without relabeling or copying existing portfolios."""
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("investments", "0010_recover_private_profile_owner")]
    operations = [
        migrations.AddField(model_name="investmentscope", name="is_demo", field=models.BooleanField(default=False)),
        migrations.AddConstraint(
            model_name="investmentscope",
            constraint=models.UniqueConstraint(
                fields=("owner_user_id", "family_id", "is_demo"),
                name="uniq_investment_scope_realm", nulls_distinct=False,
            ),
        ),
        migrations.AddConstraint(
            model_name="investmentscope",
            constraint=models.CheckConstraint(
                condition=models.Q(is_demo=False) | models.Q(family_id__isnull=True),
                name="investment_demo_personal_only",
            ),
        ),
        migrations.RemoveConstraint(model_name="investmentscope", name="uniq_investment_scope_family"),
    ]
