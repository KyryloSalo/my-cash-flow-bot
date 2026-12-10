from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("miniapp", "0024_all_photo_capture")]
    operations = [
        migrations.CreateModel(
            name="YahooQuoteCache",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("symbol", models.CharField(max_length=15, unique=True)),
                ("price", models.DecimalField(decimal_places=8, max_digits=24)),
                ("currency", models.CharField(max_length=3)),
                ("as_of", models.DateTimeField()),
                ("fetched_at", models.DateTimeField()),
            ],
            options={"db_table": "miniapp_yahoo_quote_cache", "ordering": ("symbol",)},
        ),
    ]
