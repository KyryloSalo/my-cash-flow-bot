"""Durable background PDF lifecycle: confirmation, retries and actor fencing."""
import json
from unittest.mock import patch

from django.test import RequestFactory, TestCase, override_settings
from django.utils import timezone

from common.test_helpers import ensure_telegram_user_table
from investments import services, views
from investments.models import InvestmentArtifact
from users.models import TelegramUser


@override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
class ReportJobTests(TestCase):
    def setUp(self):
        ensure_telegram_user_table()
        self.actor = TelegramUser.objects.create(tg_user_id=92401, first_name="Report Job")
        self.factory = RequestFactory()
        data = services.tax_state(self.actor.pk)
        self.payload = {
            "year": 2025, "profile": {"name": "Synthetic Report", "tax_id": "1234567890", "residency": "UA"},
            "revision": data["revision"], "source_revisions": data["source_revisions"],
            "confirmed": True, "history_confirmed": True, "background": True, "request_id": "job-request-1",
        }

    def post(self, _family_id=None, **extra):
        request = self.factory.post("/app/api/investments/report/", data=json.dumps({**self.payload, **extra}), content_type="application/json")
        with patch.object(views, "_access", return_value=self.actor), patch.object(views, "_family_scope", return_value=_family_id):
            return views.report_create(request)

    def queue(self):
        # A request must not run the expensive PDF renderer synchronously.
        with patch("investments.reports.generate_package", return_value=b"synthetic zip") as renderer:
            response = self.post()
        self.assertEqual(response.status_code, 202)
        renderer.assert_not_called()
        from investments.models import InvestmentReportJob
        job = InvestmentReportJob.objects.get(pk=json.loads(response.content)["job_id"])
        self.assertEqual(job.status, "queued")
        self.assertEqual(InvestmentArtifact.objects.count(), 0)
        return job

    def test_sync_and_queue_reject_expansion_before_writes(self):
        from investments.models import InvestmentReportJob
        from investments.report_jobs import queue
        from investments.money import DomainError
        for background in (False, True):
            for key in ('prior_loss', 'domestic_pit', 'domestic_levy'):
                for value in ('0e-100', '-0e-100', '0e100', '-0e100', '0' * 65):
                    with self.subTest(background=background, key=key, value=value):
                        response = self.post(background=background, declaration_evidence={key: value})
                        self.assertEqual(response.status_code, 400)
                        error = json.loads(response.content)['error']
                        self.assertEqual(error['code'], 'invalid_declaration_evidence')
                        self.assertEqual(error['field'], key)
                        with self.assertRaises(DomainError):
                            queue(self.actor, {**self.payload, 'declaration_evidence': {key: value}})
        self.assertEqual(InvestmentReportJob.objects.count(), 0)
        self.assertEqual(InvestmentArtifact.objects.count(), 0)

    def test_real_sync_and_queue_zip_preserve_mode_and_normalized_evidence(self):
        from io import BytesIO
        from zipfile import ZipFile
        from investments.report_jobs import execute
        from investments.models import InvestmentReportJob
        for background in (False, True):
            for mode in ('preview', 'investment_data'):
                with self.subTest(background=background, mode=mode):
                    response = self.post(background=background, mode=mode,
                        request_id=f'mode-{background}-{mode}',
                        declaration_evidence={'prior_loss': '1.234e2', 'domestic_pit': '-0e-2'})
                    self.assertEqual(response.status_code, 202 if background else 200, response.content)
                    if background:
                        job = InvestmentReportJob.objects.get(pk=json.loads(response.content)['job_id'])
                        execute(job.pk)
                        job.refresh_from_db()
                        self.assertEqual(job.status, 'ready', job.error_code)
                        artifact = job.artifact
                    else:
                        artifact = InvestmentArtifact.objects.latest('created_at')
                    self.assertEqual(artifact.snapshot['mode'], mode)
                    with ZipFile(BytesIO(bytes(artifact.content))) as archive:
                        metadata = json.loads(archive.read('metadata.json'))['caller_metadata']
                    self.assertEqual(metadata['mode'], mode)
                    self.assertEqual(metadata['declaration_evidence'], {'prior_loss': '123.4', 'domestic_pit': '-0.00'})

    def test_canonical_evidence_is_frozen_in_job_and_package(self):
        self.payload['profile'].update(full_name='Canonical Taxpayer', tax_residence='UA', residence_confirmed=True)
        evidence = {'prior_loss': '0', 'prior_loss_confirmed': True, 'domestic_pit': '0',
                    'domestic_levy': '12.34', 'domestic_withholding_confirmed': True}
        self.payload['declaration_evidence'] = evidence
        job = self.queue()
        self.assertEqual(job.payload['profile']['name'], 'Canonical Taxpayer')
        self.assertEqual(job.payload['declaration_evidence'], evidence)
        self.payload['declaration_evidence']['domestic_pit'] = '999'
        from investments.report_jobs import execute
        with patch('investments.reports.generate_package', return_value=b'zip') as renderer:
            execute(job.pk)
        job.refresh_from_db()
        self.assertEqual(job.status, 'ready')
        metadata = renderer.call_args.kwargs['metadata']
        self.assertEqual(metadata['declaration_evidence']['domestic_pit'], '0')
        self.assertEqual(metadata['evaluation_date'], timezone.localdate().isoformat())
        self.assertEqual(job.artifact.snapshot['declaration_evidence'], metadata['declaration_evidence'])
        self.assertFalse(metadata['declaration_validation']['filing_ready'])

    def test_real_zip_download_retains_canonical_evidence(self):
        from io import BytesIO
        from zipfile import ZipFile
        from investments.report_jobs import execute
        self.payload['declaration_evidence'] = {'prior_loss_confirmed': True, 'prior_loss': '0',
            'domestic_withholding_confirmed': True, 'domestic_pit': '0', 'domestic_levy': '0'}
        job = self.queue()
        execute(job.pk)
        job.refresh_from_db()
        self.assertEqual(job.status, 'ready', job.error_code)
        request = self.factory.get('/')
        with patch.object(views, '_access', return_value=self.actor):
            response = views.artifact_download(request, job.artifact_id)
        self.assertEqual(response.status_code, 200)
        with ZipFile(BytesIO(response.content)) as archive:
            metadata = json.loads(archive.read('metadata.json'))
            self.assertEqual(metadata['caller_metadata']['declaration_evidence'], self.payload['declaration_evidence'])
            self.assertEqual(metadata['declaration_fields']['f1']['R041G6'], '0.00')
            self.assertFalse(metadata['declaration_validation']['filing_ready'])
            self.assertIn('inputs.json', archive.namelist())

    def test_automatic_large_report_routing_preserves_all_rows(self):
        from investments.tests.test_master_tax import sale
        from investments.report_jobs import execute
        from investments.models import InvestmentReportJob
        for count in (500, 5000):
            with self.subTest(count=count):
                data = services.tax_state(self.actor.pk)
                data['replay']['events'] = {str(i): sale(str(i), '10000', '2000', trade_date='2025-11-01') for i in range(count)}
                self.payload['request_id'] = 'large-' + str(count)
                self.payload['declaration_evidence'] = {'all_accounts_confirmed': True, 'prior_loss_confirmed': True, 'prior_loss': '0'}
                with patch('investments.services.tax_state', return_value=data), patch('investments.reports.generate_package', return_value=b'zip') as renderer:
                    response = self.post(background=False)
                    self.assertEqual(response.status_code, 202, response.content)
                    renderer.assert_not_called()
                    job = InvestmentReportJob.objects.get(pk=json.loads(response.content)['job_id'])
                    execute(job.pk)
                job.refresh_from_db()
                self.assertEqual(job.status, 'ready')
                self.assertEqual(len(job.artifact.snapshot['calculation']['sales']), count)
                self.assertEqual(len(renderer.call_args.args[0]['sales']), count)
                from decimal import Decimal
                self.assertEqual(Decimal(job.artifact.snapshot['calculation']['f1_gross']), Decimal(count * 10000))

    def test_strict_evidence_and_filing_modes_fail_before_job_write(self):
        from investments.models import InvestmentReportJob
        for invalid in ('true', 1, None, [], {}):
            response = self.post(declaration_evidence={'prior_loss_confirmed': invalid})
            self.assertEqual(response.status_code, 400)
            self.assertEqual(json.loads(response.content)['error']['code'], 'invalid_declaration_evidence')
        for mode in ('full_declaration', 'for_filing'):
            response = self.post(mode=mode, today='2099-01-01', declaration_evidence={'identity_verified': True, 'legal_approval': True})
            self.assertEqual(response.status_code, 400)
            self.assertEqual(json.loads(response.content)['error']['code'], 'filing_not_ready')
        self.assertEqual(InvestmentReportJob.objects.count(), 0)

    def test_unknown_evidence_not_inferred_from_legacy_booleans(self):
        job = self.queue()
        self.assertEqual(job.payload['declaration_evidence'], {})
        from investments.report_jobs import execute
        with patch('investments.reports.generate_package', return_value=b'zip'):
            execute(job.pk)
        job.refresh_from_db()
        self.assertIn('prior_loss_unconfirmed', job.artifact.snapshot['declaration_validation']['blockers'])

    def test_direct_queue_and_worker_cannot_bypass_filing_gate(self):
        from investments.report_jobs import queue, execute
        from investments.money import DomainError
        with self.assertRaises(DomainError) as caught:
            queue(self.actor, {**self.payload, 'mode': 'for_filing'})
        self.assertEqual(caught.exception.code, 'filing_not_ready')
        job = self.queue()
        job.payload['mode'] = 'full_declaration'
        job.save(update_fields=['payload'])
        with patch('investments.reports.generate_package') as renderer:
            execute(job.pk)
        job.refresh_from_db()
        self.assertEqual(job.error_code, 'filing_not_ready')
        renderer.assert_not_called()

    def test_owner_and_expiry_scope_job_and_download(self):
        from datetime import timedelta
        from investments.report_jobs import execute
        stranger = TelegramUser.objects.create(tg_user_id=92402)
        job = self.queue()
        with patch('investments.reports.generate_package', return_value=b'zip'):
            execute(job.pk)
        job.refresh_from_db()
        request = self.factory.get('/')
        with patch.object(views, '_access', return_value=stranger):
            self.assertEqual(views.report_job_status(request, job.pk).status_code, 404)
            self.assertEqual(views.artifact_download(request, job.artifact_id).status_code, 404)
            self.assertEqual(json.loads(views.report_job_list(request).content)['jobs'], [])
        with patch.object(views, '_access', return_value=self.actor):
            self.assertEqual(views.artifact_download(request, job.artifact_id).status_code, 200)
        job.artifact.expires_at = timezone.now() - timedelta(seconds=1)
        job.artifact.save(update_fields=['expires_at'])
        with patch.object(views, '_access', return_value=self.actor):
            self.assertEqual(views.artifact_download(request, job.artifact_id).status_code, 404)

    def test_revision_changes_during_capture_fail_closed(self):
        job = self.queue()
        from investments.report_jobs import execute
        expected = self.payload['source_revisions']
        changed = [{**expected[0], 'revision': expected[0]['revision'] + 1}]
        with patch('investments.report_jobs.source_revisions', side_effect=[expected, changed]), patch('investments.reports.generate_package') as renderer:
            execute(job.pk)
        job.refresh_from_db()
        self.assertEqual(job.error_code, 'revision_conflict')
        renderer.assert_not_called()

    def test_background_confirmation_queues_without_rendering(self):
        job = self.queue()
        response = self.post()
        self.assertEqual(response.status_code, 202)
        self.assertEqual(json.loads(response.content)["job_id"], str(job.pk))
        from investments.models import InvestmentReportJob
        self.assertEqual(InvestmentReportJob.objects.count(), 1)

    def test_worker_retries_do_not_duplicate_or_mutate_ready_files(self):
        job = self.queue()
        from investments.report_jobs import execute
        with patch("investments.reports.generate_package", return_value=b"synthetic zip") as renderer:
            execute(str(job.pk))
            execute(str(job.pk))
        job.refresh_from_db()
        self.assertEqual(job.status, "ready")
        self.assertEqual(job.progress, 100)
        self.assertEqual(InvestmentArtifact.objects.count(), 1)
        self.assertEqual(bytes(job.artifact.content), b"synthetic zip")
        self.assertEqual(renderer.call_count, 1)
        self.assertIn("source_revisions", job.artifact.snapshot["inputs"])

    def test_revoked_actor_cannot_finish_a_queued_job(self):
        job = self.queue()
        self.actor.delete()
        from investments.report_jobs import execute
        with patch("investments.reports.generate_package") as renderer:
            execute(str(job.pk))
        job.refresh_from_db()
        self.assertEqual(job.status, "cancelled")
        self.assertEqual(job.error_code, "actor_deleted")
        self.assertEqual(InvestmentArtifact.objects.count(), 0)
        renderer.assert_not_called()

    def test_queue_rejects_boolean_revision(self):
        from investments.report_jobs import queue
        from investments.money import DomainError
        with self.assertRaises(DomainError) as caught:
            queue(self.actor, {**self.payload, 'revision': False})
        self.assertEqual(caught.exception.code, 'revision_conflict')

    def test_history_changed_before_freeze_fails_instead_of_generating_wrong_report(self):
        job = self.queue()
        command = {"action": "account", "data": {"name": "Changed", "cash_mode": "incomplete"}}
        services.commit(self.actor.pk, command, key="history-changed", expected_revision=self.payload["revision"])
        from investments.report_jobs import execute
        with patch("investments.reports.generate_package") as renderer:
            execute(str(job.pk))
        job.refresh_from_db()
        self.assertEqual(job.status, "failed")
        self.assertEqual(job.error_code, "revision_conflict")
        self.assertEqual(InvestmentArtifact.objects.count(), 0)
        renderer.assert_not_called()

    def test_confirmation_is_required_before_queue_write(self):
        response = self.post(confirmed=False)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "confirmation_required")
        self.assertEqual(InvestmentArtifact.objects.count(), 0)

    def test_personal_revision_and_every_family_source_are_checked_separately(self):
        revisions = self.payload["source_revisions"] + [{"scope": "family", "family_id": 9911, "revision": 19}]
        with patch("investments.report_jobs.source_revisions", return_value=revisions):
            response = self.post(_family_id=9911, source_revisions=revisions)
        self.assertEqual(response.status_code, 202, response.content)
        changed = [revisions[0], {**revisions[1], "revision": 20}]
        with patch("investments.report_jobs.source_revisions", return_value=changed):
            response = self.post(_family_id=9911, source_revisions=revisions)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "revision_conflict")
