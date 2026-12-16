from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('dashboard', '0002_recurring')]
    operations = [
        migrations.CreateModel(name='ActivityOverview', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('generated_at', models.DateTimeField()),
            ('online_5m', models.PositiveIntegerField()),
            ('online_60m', models.PositiveIntegerField()),
        ]),
    ]
