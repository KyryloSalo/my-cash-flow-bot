import django.db.models.deletion
import django.utils.timezone
import uuid
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("investments", "0002_scope_null_unique")]
    operations = [migrations.CreateModel(name="InvestmentArtifact", fields=[
        ("id", models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
        ("owner_tg_user_id", models.BigIntegerField(db_index=True)),
        ("family_id", models.BigIntegerField(blank=True, db_index=True, null=True)),
        ("filename", models.CharField(max_length=255)),
        ("content_type", models.CharField(max_length=255)),
        ("content", models.BinaryField()),
        ("expires_at", models.DateTimeField()),
        ("deleted_at", models.DateTimeField(blank=True, null=True)),
        ("snapshot", models.JSONField(blank=True, default=dict)),
        ("policy_version", models.CharField(max_length=64)),
        ("private", models.BooleanField(default=True)),
        ("created_at", models.DateTimeField(default=django.utils.timezone.now)),
        ("portfolio", models.ForeignKey(blank=True, null=True, on_delete=django.db.models.deletion.CASCADE, related_name="artifacts", to="investments.investmentscope")),
    ])]