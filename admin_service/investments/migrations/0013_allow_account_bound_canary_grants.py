import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('investments', '0012_investmentcanaryactivation')]
    operations = [
        migrations.AlterField(
            model_name='investmentcanaryactivation', name='identity',
            field=models.OneToOneField(null=True, on_delete=django.db.models.deletion.CASCADE,
                                       related_name='+', to='users.userauthidentity'),
        ),
        # The old code cannot use these grants; remove the grants only if reverting.
        migrations.RunSQL(migrations.RunSQL.noop,
                          'DELETE FROM investments_investmentcanaryactivation WHERE identity_id IS NULL'),
    ]
