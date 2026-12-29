"""A stale installed PWA must see the new conditions before authorizing a checkout."""
import json
import uuid

from django.test import SimpleTestCase, override_settings


@override_settings(SECURE_SSL_REDIRECT=False, ALLOWED_HOSTS=["testserver"])
class ReleaseFunnel(SimpleTestCase):
    def test_stale_consent_form_requires_refresh(self):
        for version in ("", "2026-09"):
            data = {"accepted": True, "idempotency_key": str(uuid.uuid4()), "copy_locale": "uk"}
            if version:
                data["terms_version"] = version
            response = self.client.post("/app/api/funnel/billing-consent", data=json.dumps(data),
                                        content_type="application/json")
            self.assertEqual(response.status_code, 409)
            self.assertEqual(response.json()["error"]["code"], "billing_terms_changed")

    def test_trial_snapshot_cannot_be_used_for_paid_recovery(self):
        from unittest.mock import patch
        from miniapp import funnel_views as fv

        expired = dict(access_scope="paywall", billing_access_mode="read_only", subscription_status="expired")
        shown = fv.checkout_snapshot({"trial_days": 30})
        self.assertEqual((shown["now_minor"], fv.checkout_snapshot(expired)["now_minor"]), (100, 19900))
        with (
            patch.object(fv, "get_session_user"),
            patch.object(fv, "resolve_access", return_value=expired),
            patch.object(fv, "accept_billing_consent") as accept,
        ):
            data = dict(accepted=True, idempotency_key=str(uuid.uuid4()), copy_locale="uk",
                        terms_version="2026-12-29", checkout_terms=shown)
            response = self.client.post("/app/api/funnel/billing-consent", data=json.dumps(data),
                                        content_type="application/json")
            self.assertEqual(response.status_code, 409)
            self.assertEqual(response.json()["error"]["code"], "billing_terms_changed")
            accept.assert_not_called()

    def test_retry_requires_current_terms_and_stable_intent(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from django.test import RequestFactory
        from miniapp import views

        def post(**fields):
            request = RequestFactory().post("/app/api/settings/billing",
                                            data=json.dumps(dict(action="retry", **fields)),
                                            content_type="application/json")
            return views.billing_action(request)

        self.assertFalse(getattr(views.billing_action, "csrf_exempt", False))
        with (
            patch.object(views, "_get_session_user_or_response", return_value=SimpleNamespace(tg_user_id=1234)),
            patch.object(views, "resolve_access", return_value={"has_card": True}) as access,
            patch.object(views, "_settings_payload", return_value={}),
            patch.object(views, "retry_monobank_charge", return_value={"status": "pending"}) as retry,
        ):
            key = uuid.uuid4()
            params = dict(confirmed=True, terms_version="2026-12-29", intent_key=str(key))
            self.assertEqual(post().status_code, 409)
            self.assertEqual(post(amount_minor=49900, **params).status_code, 409)
            access.return_value = {"access_scope": "family_full", "has_card": True}
            self.assertEqual(post(amount_minor=19900, **params).status_code, 409)
            retry.assert_not_called()
            access.return_value = {"has_card": True}
            for _ in range(2):
                self.assertEqual(post(amount_minor=19900, **params).status_code, 200)
                retry.assert_called_with(user_id=1234, intent_key="pwa_" + key.hex)
