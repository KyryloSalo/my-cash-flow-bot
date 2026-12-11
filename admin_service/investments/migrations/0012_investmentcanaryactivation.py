import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('investments', '0011_demo_scope'), ('users', '0010_userauthidentity')]
    operations = [
        migrations.CreateModel(
            name='InvestmentCanaryActivation',
            fields=[
                ('id', models.PositiveSmallIntegerField(default=1, editable=False, primary_key=True, serialize=False)),
                ('identity_seal', models.CharField(max_length=64)),
                ('seed_sha256', models.CharField(max_length=64)),
                ('identity', models.OneToOneField(on_delete=django.db.models.deletion.CASCADE,
                    related_name='+', to='users.userauthidentity')),
                ('scope', models.OneToOneField(on_delete=django.db.models.deletion.CASCADE,
                    related_name='+', to='investments.investmentscope')),
            ],
            options={'constraints': [models.CheckConstraint(condition=models.Q(id__in=(1, 2)),
                name='investments_canary_activation_slots')]},
        ),
    ]
