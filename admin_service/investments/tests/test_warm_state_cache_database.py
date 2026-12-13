"""Run only via the canonical isolated PostgreSQL Django runner.

Authentication/session revocation, membership and investment revision queries are
real. Only subscription entitlement resolution, selected family and valuation
provider network are synthetic seams; no financial write/provider is executed.
"""
import hashlib
import json
import statistics
import time
from datetime import timedelta
from unittest.mock import patch

from django.contrib.sessions.backends.db import SessionStore
from django.db import connection
from django.db.models import F
from django.test import RequestFactory, TestCase
from django.utils import timezone
from investments import services, views, state_cache
from investments.models import InvestmentScope
from investments.snapshots import projection_cache
from miniapp.auth import SESSION_USER_ID_KEY, SESSION_AUTH_MODE_KEY, SESSION_RECORD_TOKEN_KEY, TELEGRAM_AUTH_MODE
from users.models import TelegramUser, UserAuthSession


class WarmStateDatabaseTests(TestCase):
    def setUp(self):
        self.assertEqual(connection.vendor, "postgresql", "Use ops/investments_postgres_acceptance.py")
        self.actor = TelegramUser.objects.create(tg_user_id=829001, first_name="Synthetic warm-cache")
        token = "synthetic-warm-cache-session"
        self.auth_session = UserAuthSession.objects.create(telegram_user=self.actor,
            token_hash=hashlib.sha256(token.encode()).hexdigest(), auth_mode=TELEGRAM_AUTH_MODE,
            expires_at=timezone.now() + timedelta(hours=1), last_seen_at=timezone.now())
        self.session = SessionStore()
        self.session[SESSION_USER_ID_KEY] = self.actor.pk
        self.session[SESSION_AUTH_MODE_KEY] = TELEGRAM_AUTH_MODE
        self.session[SESSION_RECORD_TOKEN_KEY] = token
        self.session.save()
        self.scope = services._scope(self.actor.pk)
        projection_cache.clear()
        self.enterContext(patch.object(state_cache, "warm_cache", state_cache.WarmStateCache()))
        self.enterContext(patch("miniapp.views.resolve_access", return_value={"mode": "active"}))
        self.family = self.enterContext(patch.object(views, "_family_scope", return_value=None))
        self.market = self.enterContext(patch.object(services, "market_valuations", side_effect=lambda p: {**p, "synthetic_quote": True}))

    def read(self):
        request = RequestFactory().get("/app/api/investments/state/")
        request.session = self.session
        return views.state(request)

    def test_real_session_revocation_rejects_warm_payload(self):
        self.assertEqual(self.read().status_code, 200)
        UserAuthSession.objects.filter(pk=self.auth_session.pk).update(revoked_at=timezone.now())
        response = self.read()
        self.assertNotEqual(response.status_code, 200)
        self.assertIn("no-store", response["Cache-Control"])
        self.assertEqual(self.market.call_count, 1)


    def test_real_ledger_balance_change_outside_revision_invalidates_overlay(self):
        from accounts.models import Account
        account = Account.objects.create(tg_user_id=self.actor.pk, label="Synthetic cash", currency="UAH", balance="10.00", account_type="main")
        self.assertEqual(self.read().status_code, 200)
        Account.objects.filter(pk=account.pk).update(balance="25.00")
        response = self.read()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(response.content)["legacy_accounts"][0]["value"], "25.00")
        self.assertEqual(self.market.call_count, 2)
        self.scope.refresh_from_db()
        self.assertEqual(self.scope.revision, 0)


    def test_real_session_revoked_during_provider_rejects_payload(self):
        def revoke(p):
            UserAuthSession.objects.filter(pk=self.auth_session.pk).update(revoked_at=timezone.now())
            return p
        self.market.side_effect = revoke
        self.assertNotEqual(self.read().status_code, 200)

    def test_real_ledger_account_archival_replaces_warm_visible_list(self):
        from accounts.models import Account
        account = Account.objects.create(tg_user_id=self.actor.pk, label="Synthetic visible", currency="UAH", balance="10.00", account_type="main")
        self.assertEqual(self.read().status_code, 200)
        Account.objects.filter(pk=account.pk).update(is_active=False)
        response = self.read()
        self.assertEqual(json.loads(response.content)["ledger_accounts"], [])
        self.assertEqual(json.loads(response.content)["legacy_accounts"], [])
        self.assertEqual(self.market.call_count, 2)

    def test_real_scope_revision_invalidates_warm_payload(self):
        self.assertEqual(self.read().status_code, 200)
        InvestmentScope.objects.filter(pk=self.scope.pk).update(revision=F("revision") + 1)
        response = self.read()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(response.content)["revision"], self.scope.revision + 1)
        self.assertEqual(self.market.call_count, 2)

    def test_real_revision_change_during_provider_fails_closed(self):
        def write_revision(p):
            InvestmentScope.objects.filter(pk=self.scope.pk).update(revision=F("revision") + 1)
            return p
        self.market.side_effect = write_revision
        response = self.read()
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "revision_conflict")
        self.assertEqual(len(state_cache.warm_cache.entries), 0)

    def test_real_membership_removal_rejects_warm_payload(self):
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families(name, owner_user_id) VALUES (%s,%s) RETURNING id", ["Synthetic cache family", self.actor.pk])
            family_id = cursor.fetchone()[0]
            cursor.execute("INSERT INTO family_members(family_id,user_id,role) VALUES (%s,%s,'owner')", [family_id, self.actor.pk])
        self.family.return_value = family_id
        self.assertEqual(self.read().status_code, 200)
        with connection.cursor() as cursor:
            cursor.execute("UPDATE family_members SET status='removed', removed_at=now() WHERE family_id=%s AND user_id=%s", [family_id, self.actor.pk])
        response = self.read()
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "forbidden")
        self.assertEqual(self.market.call_count, 1)

    def test_real_database_synthetic_provider_reopen_measurement(self):
        def synthetic_provider(p):
            time.sleep(.02)
            return p
        self.market.side_effect = synthetic_provider
        started = time.perf_counter()
        self.assertEqual(self.read().status_code, 200)
        cold = (time.perf_counter() - started) * 1000
        samples = []
        for _ in range(30):
            started = time.perf_counter()
            self.assertEqual(self.read().status_code, 200)
            samples.append((time.perf_counter() - started) * 1000)
        self.assertEqual(self.market.call_count, 1)
        print(f"WARM_STATE_POSTGRES_SYNTHETIC reads=31 overlay_calls=1 cold_ms={cold:.3f} warm_median_ms={statistics.median(samples):.3f} warm_p95_ms={sorted(samples)[28]:.3f} provider_delay_ms=20 ledger=empty db=real_disposable")
