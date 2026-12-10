from django.db import migrations, models
import django.db.models.deletion
import uuid
from django.utils import timezone

class Migration(migrations.Migration):
    dependencies = [("investments", "0004_investmentprofile")]
    operations = [
        migrations.AddField(
            model_name="investmentevent",
            name="external_id",
            field=models.CharField(blank=True, db_index=True, default="", max_length=255),
        ),
        migrations.CreateModel(
            name="ImportBatch",
            fields=[
                ("id", models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
                ("actor_user_id", models.BigIntegerField(db_index=True)),
                ("digest", models.CharField(max_length=64)),
                ("status", models.CharField(default="committed", max_length=16)),
                ("row_ids", models.JSONField(default=list)),
                ("raw_source", models.JSONField(blank=True, default=dict)),
                ("created_at", models.DateTimeField(auto_now_add=False)),
                ("scope", models.ForeignKey(on_delete=models.deletion.CASCADE, related_name="import_batches", to="investments.investmentscope")),
            ],
        ),
    ]
