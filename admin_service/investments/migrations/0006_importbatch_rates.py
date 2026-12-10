from django.db import migrations, models
from django.utils import timezone


class Migration(migrations.Migration):
    dependencies = [("investments", "0005_importbatch")]
    operations = [migrations.AddField(
        model_name="importbatch", name="rates", field=models.JSONField(blank=True, default=list),
    ), migrations.AlterField(
        model_name="importbatch", name="created_at", field=models.DateTimeField(default=timezone.now),
    )]