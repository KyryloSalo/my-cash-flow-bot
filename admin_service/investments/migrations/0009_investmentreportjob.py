import django.db.models.deletion
import django.utils.timezone
import uuid
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("investments", "0008_import_undo")]
    operations = [
        migrations.CreateModel(
            name="InvestmentReportJob",
            fields=[
                ("id", models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
                ("owner_tg_user_id", models.BigIntegerField(db_index=True)),
                ("actor_created_at", models.DateTimeField()),
                ("family_id", models.BigIntegerField(blank=True, db_index=True, null=True)),
                ("request_key", models.CharField(max_length=128)),
                ("digest", models.CharField(max_length=64)),
                ("payload", models.JSONField()),
                ("status", models.CharField(db_index=True, default="queued", max_length=16)),
                ("progress", models.PositiveSmallIntegerField(default=0)),
                ("error_code", models.CharField(blank=True, default="", max_length=64)),
                ("attempts", models.PositiveIntegerField(default=0)),
                ("lease_token", models.UUIDField(blank=True, null=True)),
                ("lease_expires_at", models.DateTimeField(blank=True, null=True)),
                ("expires_at", models.DateTimeField()),
                ("created_at", models.DateTimeField(default=django.utils.timezone.now)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                ("artifact", models.ForeignKey(blank=True, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="jobs", to="investments.investmentartifact")),
            ],
            options={"constraints": [models.UniqueConstraint(fields=("owner_tg_user_id", "request_key"), name="uniq_investment_report_request")]},
        ),
    ]
