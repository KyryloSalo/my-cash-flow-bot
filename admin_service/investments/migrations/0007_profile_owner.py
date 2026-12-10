from django.db import migrations, models

class Migration(migrations.Migration):
    dependencies = [("investments", "0006_importbatch_rates")]
    operations = [
        migrations.AlterField(
            model_name="investmentprofile",
            name="scope",
            field=models.ForeignKey(on_delete=models.deletion.CASCADE, related_name="profiles", to="investments.investmentscope"),
        ),
        migrations.AddField(
            model_name="investmentprofile",
            name="owner_user_id",
            field=models.BigIntegerField(default=0, db_index=True),
            preserve_default=False,
        ),
        migrations.AddConstraint(
            model_name="investmentprofile",
            constraint=models.UniqueConstraint(fields=("scope", "owner_user_id"), name="uniq_investment_profile_owner"),
        ),
    ]
