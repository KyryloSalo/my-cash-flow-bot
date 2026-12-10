from django.db import migrations
from django.db.models import Exists, OuterRef


def recover_private_profile_owners(apps, schema_editor):
    """Only private scopes establish an unambiguous historical owner.

    Keep both rows untouched when an owner-bound profile already exists: merging
    or deleting either profile would require a separate, explicit conflict policy.
    """
    Profile = apps.get_model("investments", "InvestmentProfile")
    Scope = apps.get_model("investments", "InvestmentScope")
    alias = schema_editor.connection.alias
    profiles = Profile.objects.using(alias)
    for scope in Scope.objects.using(alias).filter(
        family_id__isnull=True, owner_user_id__gt=0
    ).iterator():
        existing_owner = profiles.filter(
            scope_id=OuterRef("scope_id"), owner_user_id=scope.owner_user_id
        )
        profiles.filter(scope_id=scope.pk, owner_user_id=0).filter(
            ~Exists(existing_owner)
        ).update(owner_user_id=scope.owner_user_id)


class Migration(migrations.Migration):
    dependencies = [("investments", "0009_investmentreportjob")]
    operations = [
        # Reversing schema history must not erase recovered ownership.
        migrations.RunPython(recover_private_profile_owners, migrations.RunPython.noop),
    ]
