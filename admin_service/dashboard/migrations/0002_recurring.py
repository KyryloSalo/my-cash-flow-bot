from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('dashboard', '0001_initial')]
    operations = [
        migrations.CreateModel(name='FirstAccess', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('granted_at', models.DateTimeField(db_index=True)),
            ('source', models.CharField(max_length=16)),
            ('user', models.OneToOneField(on_delete=models.CASCADE, related_name='first_access', to='users.telegramuser')),
        ]),
        migrations.CreateModel(name='RecurringSnapshot', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('day', models.DateField(unique=True)),
            ('captured_at', models.DateTimeField()),
            ('population', models.PositiveIntegerField()),
        ]),
        migrations.CreateModel(name='RecurringMember', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('currency', models.CharField(max_length=16)),
            ('monthly', models.DecimalField(max_digits=20, decimal_places=8, null=True)),
            ('owner', models.ForeignKey(null=True, on_delete=models.SET_NULL, to='users.telegramuser')),
            ('snapshot', models.ForeignKey(on_delete=models.CASCADE, related_name='members', to='dashboard.recurringsnapshot')),
        ], options={'constraints': [models.UniqueConstraint(fields=['snapshot', 'owner'], name='recurring_snapshot_owner')]}),
    ]
