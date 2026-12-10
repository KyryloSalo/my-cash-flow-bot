from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("investments", "0007_profile_owner")]
    operations = [
        migrations.AddField(model_name="investmentaccount", name="voided_at", field=models.DateTimeField(null=True, blank=True)),
        migrations.AddField(model_name="instrument", name="voided_at", field=models.DateTimeField(null=True, blank=True)),
        migrations.AddField(model_name="pricesnapshot", name="voided_at", field=models.DateTimeField(null=True, blank=True)),
        migrations.AddField(model_name="importbatch", name="effects", field=models.JSONField(default=dict, blank=True)),
        migrations.AddField(model_name="importbatch", name="undo", field=models.JSONField(default=dict, blank=True)),
    ]
