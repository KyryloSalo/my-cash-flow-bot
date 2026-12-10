from django.db import migrations, models
import django.db.models.deletion

class Migration(migrations.Migration):
    dependencies = [("investments", "0003_investmentartifact")]
    operations = [migrations.CreateModel(name="InvestmentProfile", fields=[
        ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
        ("tax_year", models.PositiveSmallIntegerField(blank=True, null=True)),
        ("residency", models.CharField(blank=True, default="", max_length=2)),
        ("fullness", models.CharField(blank=True, default="", max_length=32)),
        ("fields", models.JSONField(blank=True, default=dict)),
        ("revision", models.PositiveIntegerField(default=1)),
        ("updated_at", models.DateTimeField(auto_now=True)),
        ("scope", models.OneToOneField(on_delete=django.db.models.deletion.CASCADE, related_name="profile", to="investments.investmentscope")),
    ])]
