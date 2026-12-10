"""Release availability, independent of calculation/filing readiness."""
import json
from types import SimpleNamespace
from unittest.mock import patch

from django.conf import settings
from django.http import HttpResponse
from django.test import RequestFactory, SimpleTestCase, override_settings

from investments import views, report_jobs


class TaxReleaseGateTests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()

    def test_default_is_off(self):
        import os
        if "INVESTMENTS_TAX_INTERNAL_ENABLED" not in os.environ:
            self.assertIs(getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", None), False)

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_off_blocks_calculation_and_declaration_before_services(self):
        for view in (views.tax_preview, views.report_create):
            with self.subTest(view=view.__name__), patch.object(views, "_access", return_value=SimpleNamespace(pk=1)) as access, patch.object(views, "_services") as services:
                response = view(self.factory.post("/", data='{"background":true}', content_type="application/json"))
                self.assertEqual(response.status_code, 404)
                self.assertEqual(json.loads(response.content)["error"]["code"], "tax_coming_soon")
                access.assert_called_once()
                services.assert_not_called()
                self.assertIn("no-store", response["Cache-Control"])

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_off_preserves_authorization_boundary(self):
        with patch.object(views, "_access", return_value=HttpResponse(status=401)):
            self.assertEqual(views.tax_preview(self.factory.post("/")).status_code, 401)

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
    def test_on_reaches_existing_year_validation(self):
        for view in (views.tax_preview, views.report_create):
            with self.subTest(view=view.__name__), patch.object(views, "_access", return_value=SimpleNamespace(pk=1)):
                response = view(self.factory.post("/", data='{}', content_type="application/json"))
                self.assertEqual(response.status_code, 400)
                self.assertEqual(json.loads(response.content)["error"]["code"], "invalid_year")

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_public_template_has_no_tax_form(self):
        response = self.client.get("/app/?source=pwa")
        self.assertNotContains(response, 'id="investmentsApp"')
        self.assertNotContains(response, 'id="invTaxForm"')

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
    def test_legacy_entry_does_not_render_investments_even_with_tax_opt_in(self):
        response = self.client.get("/app/?source=pwa")
        self.assertNotContains(response, 'id="investmentsApp"')
        self.assertNotContains(response, 'id="invTaxForm"')

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_off_blocks_tax_job_list_and_status(self):
        from investments.models import InvestmentReportJob
        with patch.object(views, "_access", return_value=SimpleNamespace(pk=1, created_at=None)), patch.object(InvestmentReportJob.objects, "filter") as query:
            query.return_value.order_by.return_value = []
            query.return_value.first.return_value = None
            for response in (views.report_job_list(self.factory.get("/")), views.report_job_status(self.factory.get("/"), "unused")):
                self.assertEqual(response.status_code, 404)
                self.assertEqual(json.loads(response.content)["error"]["code"], "tax_coming_soon")

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_off_blocks_tax_artifact_but_preserves_export_download(self):
        from investments.models import InvestmentArtifact
        for kind, status in (("export", 200), ("declaration", 404)):
            artifact = SimpleNamespace(snapshot={"kind": kind}, content=b"synthetic", filename="synthetic.zip", content_type="application/zip")
            with patch.object(views, "_access", return_value=SimpleNamespace(tg_user_id=1)), patch.object(InvestmentArtifact.objects, "filter") as query:
                query.return_value.first.return_value = artifact
                response = views.artifact_download(self.factory.get("/"), "unused")
                self.assertEqual(response.status_code, status)

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=False)
    def test_off_pauses_existing_tax_jobs_without_consuming_them(self):
        self.assertIsNone(report_jobs.execute("unused"))
        self.assertEqual(report_jobs.recover(), 0)
        with self.assertRaisesMessage(ValueError, "Податки"):
            report_jobs.queue(SimpleNamespace(pk=1), {})