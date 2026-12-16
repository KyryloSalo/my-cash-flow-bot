from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('common', '0001_initial')]
    operations = [
        migrations.CreateModel(name='PaymentSweep', fields=[
            ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
            ('started_at', models.DateTimeField()),
            ('before_paid_at', models.DateTimeField()),
            ('before_payment_id', models.BigIntegerField()),
        ]),
    ]
