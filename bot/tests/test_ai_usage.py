"""Synthetic offline provider envelopes; never call provider endpoints."""
import asyncio
import unittest


class ProviderUsageTests(unittest.TestCase):
    def test_internal_http_text_route_keeps_body_contract(self):
        import json
        from unittest.mock import patch
        import api_server

        # Full bot discovery installs a partial httpx stub. Exercise the actual
        # ASGI app without depending on TestClient or changing global imports.
        scope = {
            "type": "http", "method": "POST", "path": "/internal/miniapp/parse-text",
            "scheme": "http", "http_version": "1.1", "query_string": b"",
            "headers": [(b"content-type", b"application/json"), (b"x-internal-token", b"synthetic")],
        }
        body = json.dumps({"text": "PRIVATE", "default_currency": "UAH"}).encode()
        requests = iter([{"type": "http.request", "body": body}])
        messages = []

        async def receive():
            return next(requests, {"type": "http.disconnect"})

        async def send(message):
            messages.append(message)

        with patch.object(api_server.config, "BILLING_INTERNAL_TOKEN", "synthetic"), patch.object(
            api_server, "build_miniapp_text_parse_payload", return_value={"intent": "expense"}
        ) as parse:
            asyncio.run(api_server.create_app()(scope, receive, send))
        self.assertEqual(messages[0]["type"], "http.response.start")
        self.assertEqual(messages[0]["status"], 200)
        parse.assert_called_once()
        self.assertEqual(parse.call_args.kwargs["text"], "PRIVATE")
        response = b"".join(m["body"] for m in messages if m["type"] == "http.response.body")
        self.assertEqual(json.loads(response), {"intent": "expense", "_ai_usage": {"provider": "local"}})

    def test_aggregates_all_calls_and_keeps_missing_usage_unknown(self):
        from ai_usage import collect_usage, capture_provider
        @collect_usage(provider='openai')
        async def parse():
            capture_provider({'usage':{'input_tokens':10,'output_tokens':2}})
            capture_provider({'usage':{'input_tokens':4,'output_tokens':1}})
            return {'mode':'single_tx'}
        result = asyncio.run(parse())
        self.assertEqual(result['_ai_usage'], {'provider':'openai','input_tokens':14,'output_tokens':3})
        @collect_usage(provider='openai')
        async def missing():
            capture_provider({'text':'PRIVATE'})
            return {}
        self.assertEqual(asyncio.run(missing())['_ai_usage'], {'provider':'openai'})

    def test_real_stt_adapter_captures_synthetic_response_usage(self):
        from unittest.mock import AsyncMock, patch
        from types import SimpleNamespace
        from ai_usage import collect_usage
        import stt
        response=SimpleNamespace(raise_for_status=lambda:None, headers={'x-request-id':'req_synthetic_stt'}, json=lambda:{'text':'PRIVATE','usage':{'input_tokens':4,'output_tokens':0}})
        client=AsyncMock()
        client.__aenter__.return_value=client
        client.post.return_value=response
        @collect_usage(provider='openai')
        async def parse():
            value=await stt.transcribe_audio_bytes(b'PRIVATE',filename='synthetic.ogg',mime_type='audio/ogg')
            return {'transcript':value.text}
        with patch.object(stt,'OPENAI_API_KEY','synthetic'),patch.object(stt.httpx,'AsyncClient',return_value=client):
            facts=asyncio.run(parse())['_ai_usage']
        self.assertEqual(facts['input_tokens'],4)
        self.assertTrue(facts['receipt_key'].startswith('openai:'))

    def test_provider_receipt_keys_are_content_free_and_stable(self):
        from ai_usage import collect_usage, capture_provider
        @collect_usage(provider='openai')
        async def parse():
            capture_provider({'id':'resp_synthetic_1','usage':{'input_tokens':1,'output_tokens':2}})
            return {}
        result=asyncio.run(parse())['_ai_usage']
        self.assertTrue(result['receipt_key'].startswith('openai:'))
        self.assertNotIn('resp_synthetic',result['receipt_key'])
        self.assertEqual(result,asyncio.run(parse())['_ai_usage'])

    def test_failure_preserves_allowlisted_usage_only(self):
        from fastapi import HTTPException
        from ai_usage import collect_usage, capture_provider
        import json
        @collect_usage(provider='openai')
        async def parse():
            capture_provider({'usage':{'input_tokens':6,'output_tokens':0},'text':'PRIVATE','id':'secret-id'})
            raise HTTPException(status_code=503,detail='Unavailable')
        with self.assertRaises(HTTPException) as raised:
            asyncio.run(parse())
        facts=json.loads(raised.exception.headers['X-AI-Usage'])
        self.assertNotIn('secret-id',json.dumps(facts))
        facts.pop('receipt_key',None)
        self.assertEqual(facts,{'provider':'openai','input_tokens':6,'output_tokens':0})
