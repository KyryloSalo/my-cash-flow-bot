"""HTTP trust-boundary tests; persistent scenario tests exercise real services."""
import json
from types import SimpleNamespace
from unittest.mock import patch

from django.test import RequestFactory, SimpleTestCase, override_settings
from django.utils import timezone

from investments import views


class InvestmentsApiTests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.actor = SimpleNamespace(pk=123, tg_user_id=123, created_at=timezone.now())
        self.real_family_scope = views._family_scope
        scope_patch = patch.object(views, "_family_scope", return_value=None)
        self.scope = scope_patch.start()
        self.addCleanup(scope_patch.stop)

    def test_prepare_signs_server_draft_and_commit_ignores_client_financial_fields(self):
        draft = {"command": {"action": "event", "data": {"kind": "buy", "price": "12.34"}},
                 "scope_id": "00000000-0000-0000-0000-000000000041", "revision": 2, "preview": {}}
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            services.return_value.prepare.return_value = draft
            preview = views.prepare(self.factory.post("/app/api/investments/prepare/", json.dumps(draft["command"]), content_type="application/json"))
            self.assertEqual(json.loads(preview.content)["draft"], draft)
            token = json.loads(preview.content)["draft_token"]
            services.return_value.commit.return_value = {"ok": True}
            response = views.commit(self.factory.post("/app/api/investments/commit/", json.dumps({"draft_token": token, "data": {"price": "0"}}), content_type="application/json"))
            self.assertEqual(response.status_code, 200)
            args, kwargs = services.return_value.commit.call_args
            self.assertEqual(args, (self.actor.pk, {k: v for k, v in draft.items() if k != "preview"}))
            services.return_value.prepare.assert_called_once_with(self.actor.pk, draft["command"], family_id=None, compact=True)
            self.assertTrue(kwargs["idempotency_key"])
            self.assertIs(kwargs["compact"], True)

    def test_bad_signature_has_no_service_side_effect(self):
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            response = views.commit(self.factory.post("/", '{"draft_token":"invalid"}', content_type="application/json"))
            self.assertEqual(response.status_code, 400)
            services.assert_not_called()

    def test_legacy_confirmation_without_scope_instance_is_rejected(self):
        from investments.drafts import seal_draft
        from django.conf import settings
        token = seal_draft({"command":{"action":"account","data":{"name":"Old"}},
                            "revision":0,"_scope_family_id":None},
                           actor_id=self.actor.pk,key=settings.SECRET_KEY)
        with patch.object(views,"_access",return_value=self.actor), patch.object(views,"_services") as services:
            services.return_value.commit.return_value = {}
            response = views.commit(self.factory.post("/",json.dumps({"draft_token":token}),content_type="application/json"))
            self.assertEqual(response.status_code,400)
            services.return_value.commit.assert_not_called()

    def test_cross_actor_draft_cannot_commit(self):
        from investments.drafts import seal_draft
        from django.conf import settings
        token = seal_draft({"action": "event"}, actor_id=456, key=settings.SECRET_KEY)
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            response = views.commit(self.factory.post("/", json.dumps({"draft_token": token}), content_type="application/json"))
            self.assertEqual(response.status_code, 400)
            services.assert_not_called()

    def test_non_object_json_is_a_structured_error(self):
        with patch.object(views, "_access", return_value=self.actor):
            response = views.prepare(self.factory.post("/", "[]", content_type="application/json"))
            self.assertEqual(response.status_code, 400)
            self.assertEqual(json.loads(response.content)["error"]["code"], "invalid_request")

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
    def test_unsupported_year_has_structured_error_and_no_state_access(self):
        for endpoint in (views.tax_preview, views.report_create):
            for year in (2024, True, "2025", None):
                with self.subTest(endpoint=endpoint.__name__, year=year), \
                     patch.object(views, "_access", return_value=self.actor), \
                     patch.object(views, "_services") as services:
                    payload = {"year": year, "confirmed": True, "revision": 1,
                               "profile": {"name": "Тест", "tax_id": "0000000000", "residency": "UA"}}
                    response = endpoint(self.factory.post("/", json.dumps(payload), content_type="application/json"))
                    self.assertEqual(response.status_code, 400)
                    self.assertEqual(json.loads(response.content)["error"]["code"], "invalid_year")
                    services.assert_not_called()

    def test_routes_resolve_in_existing_pwa(self):
        from django.urls import resolve, reverse
        # These names resolve to guarded wrappers, never directly to internal views.
        for name, handler in (("state", views.state), ("prepare", views.prepare), ("commit", views.commit)):
            endpoint = resolve(reverse("miniapp:investment-" + name)).func
            self.assertIsNot(endpoint, handler)
            self.assertEqual(endpoint.__name__, "canary_" + name)
            request = self.factory.get(reverse("miniapp:investment-" + name))
            with patch("miniapp.investments_canary_boundary.authorized_canary_actor", return_value=None), patch.object(views, "_services") as services:
                response = endpoint(request)
            self.assertEqual(response.status_code, 403)
            self.assertEqual(json.loads(response.content)["error"]["code"], "investments_canary_denied")
            services.assert_not_called()

    def test_state_uses_existing_identity_id_and_never_caches_private_data(self):
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            services.return_value.state.return_value = {"accounts": []}
            response = views.state(self.factory.get("/", {"family_id": 999999, "scope": "family"}))
            services.return_value.state.assert_called_once_with(self.actor.pk, family_id=None, cached=True)
            self.assertEqual(json.loads(response.content)["scope"], {"type": "personal", "family_id": None})
            self.assertIn("no-store", response["Cache-Control"])
            self.assertIn("private", response["Cache-Control"])

    def test_state_does_not_wire_already_normalized_data_twice(self):
        value={'accounts':[], 'cash':{'synthetic':{'UAH':'100.123456789012345678'}}}
        with patch.object(views,'_access',return_value=self.actor), patch.object(views,'_services') as service:
            service.return_value.state.return_value=value
            with patch.object(views,'wire',wraps=views.wire) as normalize:
                response=views.state(self.factory.get('/'))
            self.assertEqual(json.loads(response.content)['cash'],value['cash'])
            normalize.assert_not_called()

    def test_get_cannot_prepare_or_commit_financial_writes(self):
        with patch.object(views, "_services") as services:
            self.assertEqual(views.prepare(self.factory.get("/")).status_code, 405)
            self.assertEqual(views.commit(self.factory.get("/")).status_code, 405)
            services.assert_not_called()

    def test_export_uses_authorized_scope_and_is_not_cached(self):
        from investments.exchange import read_package
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            services.return_value.state.return_value = {"accounts": [], "instruments": [], "events": [], "rates": {}, "replay": {"lots": [], "allocations": []}}
            response = views.export_data(self.factory.get("/", {"format": "csv"}))
            self.assertEqual(response.status_code, 200)
            self.assertEqual(read_package(response.content)["events"], [])
            services.return_value.state.assert_called_once_with(self.actor.pk, family_id=None)
            self.assertIn("no-store", response["Cache-Control"])

    def test_import_parse_has_no_writes_and_exposes_references_for_mapping(self):
        import base64
        from investments.exchange import export_package
        content = base64.b64encode(export_package({"events": [{"id": "e", "account_id": "other-a", "instrument_id": "other-i"}]})).decode()
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            response = views.import_parse(self.factory.post("/", json.dumps({"filename": "input.zip", "content": content}), content_type="application/json"))
            self.assertEqual(response.status_code, 200)
            self.assertEqual(json.loads(response.content)["references"]["accounts"], ["other-a"])
            services.assert_not_called()

    def test_export_post_creates_actor_bound_protected_download_and_applies_filters(self):
        from investments.exchange import read_package
        from investments.models import InvestmentArtifact
        state = {"revision": 7, "accounts": [{"id": "a"}, {"id": "b"}], "instruments": [],
                 "events": [{"id": "old", "account_id": "a", "trade_date": "2024-01-01"},
                            {"id": "wanted", "account_id": "a", "trade_date": "2025-01-01"},
                            {"id": "other", "account_id": "b", "trade_date": "2025-01-01"}],
                 "rates": {}, "replay": {"lots": [], "allocations": []}}
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services, patch.object(InvestmentArtifact, "objects") as artifacts:
            services.return_value.state.return_value = state
            artifacts.create.return_value = SimpleNamespace(pk="e11f7e2a-b606-4710-866e-f6c8d37410d0")
            response = views.export_data(self.factory.post("/", json.dumps({"format": "csv", "delivery": "download", "filters": {"account_ids": ["a"], "year": 2025}}), content_type="application/json"))
            self.assertEqual(response.status_code, 200)
            result = json.loads(response.content)
            self.assertIn("/app/", result["url"])
            fields = artifacts.create.call_args.kwargs
            self.assertEqual(fields["owner_tg_user_id"], self.actor.tg_user_id)
            self.assertTrue(fields["private"])
            self.assertEqual([row["id"] for row in read_package(fields["content"])["events"]], ["wanted"])
            self.assertEqual(fields["snapshot"]["revision"], 7)
            self.assertIn("no-store", response["Cache-Control"])

    def test_export_rejects_unowned_filter_without_creating_a_file(self):
        from investments.models import InvestmentArtifact
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services, patch.object(InvestmentArtifact, "objects") as artifacts:
            services.return_value.state.return_value = {"accounts": [{"id": "mine"}], "instruments": [], "events": []}
            response = views.export_data(self.factory.post("/", json.dumps({"filters": {"account_ids": ["someone-else"]}}), content_type="application/json"))
            self.assertEqual(response.status_code, 400)
            self.assertEqual(json.loads(response.content)["error"]["code"], "invalid_filter")
            artifacts.create.assert_not_called()

    def test_report_download_denies_unowned_or_expired_file(self):
        from investments.models import InvestmentArtifact
        with patch.object(views, "_access", return_value=self.actor), patch.object(InvestmentArtifact, "objects") as objects:
            objects.filter.return_value.first.return_value = None
            response = views.artifact_download(self.factory.get("/"), "e11f7e2a-b606-4710-866e-f6c8d37410d0")
            self.assertEqual(response.status_code, 404)
            self.assertEqual(objects.filter.call_args.kwargs["owner_tg_user_id"], self.actor.tg_user_id)
            self.assertTrue(objects.filter.call_args.kwargs["deleted_at__isnull"])

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_internal_tax_and_report_guard_has_no_side_effects(self):
        from investments.models import InvestmentArtifact, InvestmentReportJob
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services, patch.object(InvestmentArtifact, "objects") as artifacts, patch.object(InvestmentReportJob, "objects") as jobs, patch("common.telegram_upload.send_telegram_document") as sender:
            for endpoint in (views.tax_preview, views.report_create):
                response = endpoint(self.factory.post("/", {}, content_type="application/json"))
                self.assertEqual(response.status_code, 404)
                self.assertEqual(json.loads(response.content)["error"]["code"], "tax_coming_soon")
            services.assert_not_called()
            self.assertEqual(artifacts.mock_calls, [])
            self.assertEqual(jobs.mock_calls, [])
            sender.assert_not_called()

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
    def test_internal_opt_in_never_enables_guarded_tax_or_report_routes(self):
        from django.urls import resolve, reverse
        from investments.models import InvestmentArtifact, InvestmentReportJob
        with patch("miniapp.investments_canary_boundary.authorized_canary_actor", return_value=self.actor), patch.object(views, "tax_preview") as tax, patch.object(views, "report_create") as report, patch.object(views, "_services") as services, patch.object(InvestmentArtifact, "objects") as artifacts, patch.object(InvestmentReportJob, "objects") as jobs, patch("common.telegram_upload.send_telegram_document") as sender:
            for name in ("tax", "report"):
                url = reverse("miniapp:investment-" + name)
                response = resolve(url).func(self.factory.post(url, {}, content_type="application/json"))
                self.assertEqual(response.status_code, 503)
                self.assertEqual(json.loads(response.content)["error"]["code"], "investments_canary_demo_unavailable")
            for dependency in (tax, report, services, sender):
                dependency.assert_not_called()
            self.assertEqual(artifacts.mock_calls, [])
            self.assertEqual(jobs.mock_calls, [])

    def test_new_routes_exist(self):
        from django.urls import reverse
        for name in ("investment-export", "investment-import-parse", "investment-report"):
            self.assertTrue(reverse("miniapp:" + name).startswith("/app/"))

    def test_json_parser_is_bounded_but_accepts_large_import_metadata(self):
        payload = {"raw_source": "synthetic" * 100000}
        request = self.factory.post("/", json.dumps(payload), content_type="application/json")
        self.assertEqual(views._body(request), payload)

    def test_export_telegram_uses_only_the_authenticated_chat(self):
        from django.test import override_settings
        from investments.models import InvestmentArtifact
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services, patch.object(InvestmentArtifact, "objects") as artifacts, override_settings(TELEGRAM_BOT_TOKEN="synthetic-unit-only"), patch("common.telegram_upload.send_telegram_document", return_value={"ok": True}) as sender:
            services.return_value.state.return_value = {"accounts": [], "instruments": [], "events": [], "replay": {}, "revision": 0}
            artifacts.create.return_value = SimpleNamespace(pk="e11f7e2a-b606-4710-866e-f6c8d37410d0")
            response = views.export_data(self.factory.post("/", json.dumps({"delivery": "telegram", "chat_id": 99999}), content_type="application/json"))
            self.assertEqual(response.status_code, 200)
            self.assertTrue(json.loads(response.content)["telegram_sent"])
            self.assertEqual(sender.call_args.kwargs["chat_id"], self.actor.tg_user_id)

    def test_family_helper_reuses_canonical_server_context(self):
        with patch("miniapp.services._resolve_finance_scope", return_value=SimpleNamespace(is_family=True, family_id=77)) as resolve:
            self.assertEqual(self.real_family_scope(self.actor), 77)
            resolve.assert_called_once_with(self.actor, refresh=True)

    def test_client_family_id_cannot_override_the_server_scope(self):
        self.scope.return_value = 77
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            services.return_value.state.return_value = {"accounts": []}
            response = views.state(self.factory.get("/", {"family_id": 999}))
            self.assertEqual(response.status_code, 200)
            services.return_value.state.assert_called_once_with(self.actor.pk, family_id=77, cached=True)

    def test_family_context_change_invalidates_signed_confirmation(self):
        self.scope.return_value = 77
        draft = {"command": {"action": "account", "data": {"name": "Reviewed family account"}},
                 "scope_id": "00000000-0000-0000-0000-000000000077", "revision": 0, "preview": {}}
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_services") as services:
            services.return_value.prepare.return_value = draft
            response = views.prepare(self.factory.post("/", json.dumps(draft["command"]), content_type="application/json"))
            token = json.loads(response.content)["draft_token"]
            self.scope.return_value = None
            response = views.commit(self.factory.post("/", json.dumps({"draft_token": token}), content_type="application/json"))
            self.assertEqual(response.status_code, 400)
            services.return_value.commit.assert_not_called()
