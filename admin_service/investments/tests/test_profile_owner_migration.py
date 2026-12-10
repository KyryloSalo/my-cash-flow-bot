"""Synthetic PostgreSQL regression for historical private profile ownership."""
from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django.test import TransactionTestCase


class ProfileOwnerMigrationTests(TransactionTestCase):
    def test_private_legacy_owner_recovered_without_changing_other_profiles(self):
        executor = MigrationExecutor(connection)
        latest = executor.loader.graph.leaf_nodes("investments")
        self.addCleanup(lambda: MigrationExecutor(connection).migrate(latest))
        old = [("investments", "0006_importbatch_rates")]
        executor.migrate(old)
        apps = executor.loader.project_state(old).apps
        Scope = apps.get_model("investments", "InvestmentScope")
        Profile = apps.get_model("investments", "InvestmentProfile")
        private = Scope.objects.create(owner_user_id=101, family_id=None)
        family = Scope.objects.create(owner_user_id=102, family_id=9001)
        collision = Scope.objects.create(owner_user_id=103, family_id=None)
        assigned = Scope.objects.create(owner_user_id=104, family_id=None)
        invalid = Scope.objects.create(owner_user_id=0, family_id=None)
        negative = Scope.objects.create(owner_user_id=-1, family_id=None)
        rows = {}
        for scope in (private, family, collision, assigned, invalid, negative):
            row = Profile.objects.create(scope=scope, tax_year=2025, residency="UA",
                                         fullness="complete", fields={"name": "synthetic", "nested": [1, 2]},
                                         revision=7)
            rows[scope.pk] = Profile.objects.filter(pk=row.pk).values().get()
        after_owner = [("investments", "0007_profile_owner")]
        executor = MigrationExecutor(connection)
        executor.migrate(after_owner)
        Profile = executor.loader.project_state(after_owner).apps.get_model("investments", "InvestmentProfile")
        self.assertEqual(Profile.objects.get(pk=rows[private.pk]["id"]).owner_user_id, 0)
        Profile.objects.filter(pk=rows[assigned.pk]["id"]).update(owner_user_id=777)
        modern = Profile.objects.create(scope_id=collision.pk, owner_user_id=103,
                                       tax_year=2026, fields={"modern": True}, revision=3)
        modern_before = Profile.objects.filter(pk=modern.pk).values().get()
        count = Profile.objects.count()
        executor = MigrationExecutor(connection)
        executor.migrate(latest)
        Profile = executor.loader.project_state(latest).apps.get_model("investments", "InvestmentProfile")
        self.assertEqual(Profile.objects.count(), count)
        for scope, owner in ((private, 101), (family, 0), (collision, 0),
                             (assigned, 777), (invalid, 0), (negative, 0)):
            with self.subTest(scope_owner=scope.owner_user_id, family=scope.family_id):
                expected = {**rows[scope.pk], "owner_user_id": owner}
                self.assertEqual(Profile.objects.filter(pk=expected["id"]).values().get(), expected)
        self.assertEqual(Profile.objects.filter(pk=modern.pk).values().get(), modern_before)
        self.assertFalse(Profile.objects.filter(scope_id=family.pk, owner_user_id=102).exists())
        self.assertTrue(Profile.objects.filter(scope_id=private.pk, owner_user_id=101).exists())
        # Re-running forward data recovery must be harmless and rollback must not
        # strip ownership that has already been recovered.
        snapshot = list(Profile.objects.order_by("pk").values())
        executor = MigrationExecutor(connection)
        executor.migrate([("investments", "0009_investmentreportjob")])
        executor = MigrationExecutor(connection)
        executor.migrate(latest)
        self.assertEqual(list(Profile.objects.order_by("pk").values()), snapshot)
