"""Private investment state may compress transport, never cache across actors."""
import gzip
import json
from types import SimpleNamespace
from unittest.mock import patch

from django.test import RequestFactory, SimpleTestCase

from investments import views


class PrivateStateCompressionTests(SimpleTestCase):
    def test_large_authenticated_state_uses_htb_gzip_without_weakening_no_store(self):
        payload = {'revision': 7, 'accounts': [{'name': 'Synthetic ' + 'x' * 2500} for _ in range(220)]}
        actor = SimpleNamespace(pk=7, created_at='synthetic-created-at')
        request = RequestFactory().get('/app/api/investments/state/', HTTP_ACCEPT_ENCODING='gzip, deflate')
        with patch.object(views, '_access', return_value=actor), \
             patch.object(views, '_family_scope', return_value=None), \
             patch('investments.state_cache.warm_state', return_value=payload):
            response = views.state(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers.get('Content-Encoding'), 'gzip')
        self.assertIn('Accept-Encoding', response.headers.get('Vary', ''))
        self.assertIn('no-store', response.headers.get('Cache-Control', ''))
        decoded = gzip.decompress(response.content)
        self.assertEqual(json.loads(decoded), payload)
        self.assertLess(len(response.content), len(decoded) // 2)

    def test_client_without_gzip_receives_same_private_json_with_no_store(self):
        payload = {'revision': 7, 'accounts': [{'name': 'Synthetic ' + 'x' * 2500} for _ in range(220)]}
        actor = SimpleNamespace(pk=7, created_at='synthetic-created-at')
        request = RequestFactory().get('/app/api/investments/state/', HTTP_ACCEPT_ENCODING='identity')
        with patch.object(views, '_access', return_value=actor), \
             patch.object(views, '_family_scope', return_value=None), \
             patch('investments.state_cache.warm_state', return_value=payload):
            response = views.state(request)
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.headers.get('Content-Encoding'))
        self.assertIn('no-store', response.headers.get('Cache-Control', ''))
        self.assertEqual(json.loads(response.content), payload)
