"""Request-scoped content-free provider usage; no pricing assumptions."""
from contextvars import ContextVar
from functools import wraps
import json

_calls = ContextVar('ai_provider_calls', default=None)


def capture_provider(payload, *, request_id=None):
    calls = _calls.get()
    if calls is None:
        return
    usage = payload.get('usage', {}) if isinstance(payload, dict) else {}
    facts = {}
    if not request_id and isinstance(payload, dict):
        request_id = payload.get('id')
    if isinstance(request_id, str) and 0 < len(request_id) <= 256:
        facts['_request_id'] = request_id
    if isinstance(usage, dict):
        for key in ('input_tokens','output_tokens'):
            value = usage.get(key)
            if type(value) is int and 0 <= value <= 2147483647:
                facts[key] = value
    calls.append(facts)


def collect_usage(*, provider):
    def decorate(fn):
        @wraps(fn)
        async def wrapped(*args, **kwargs):
            calls = []
            token = _calls.set(calls)
            def metadata():
                result = {'provider':provider}
                if calls and all('_request_id' in call for call in calls):
                    from hashlib import sha256
                    ids = sorted(call['_request_id'] for call in calls)
                    digest = sha256(json.dumps(ids, separators=(',',':')).encode('utf-8')).hexdigest()
                    result['receipt_key'] = provider + ':' + digest
                for key in ('input_tokens','output_tokens'):
                    if calls and all(key in call for call in calls):
                        total = sum(call[key] for call in calls)
                        if total <= 2147483647:
                            result[key] = total
                return result
            try:
                result = await fn(*args, **kwargs)
                result['_ai_usage'] = metadata()
                return result
            except Exception as exc:
                # FastAPI HTTP errors can carry safe accounting facts to the internal client.
                from fastapi import HTTPException
                if isinstance(exc, HTTPException):
                    exc.headers = {**(exc.headers or {}), 'X-AI-Usage':json.dumps(metadata(), separators=(',',':'))}
                raise
            finally:
                _calls.reset(token)
        return wrapped
    return decorate
