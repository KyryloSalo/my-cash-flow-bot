from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("investments", "0001_initial")]
    operations = [migrations.RemoveConstraint(model_name="investmentscope", name="uniq_investment_scope"), migrations.AddConstraint(model_name="investmentscope", constraint=models.UniqueConstraint(fields=("owner_user_id", "family_id"), name="uniq_investment_scope_family", nulls_distinct=False))]
