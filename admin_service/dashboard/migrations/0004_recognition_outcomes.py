from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('dashboard', '0003_activity_overview')]
    operations = [
        migrations.AddField(model_name='aiusage', name=name, field=models.BooleanField(null=True))
        for name in ('parsed', 'corrected', 'confirmed')
    ]
