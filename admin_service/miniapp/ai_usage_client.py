"""Allowlisted accounting headers from the authenticated internal parser only."""
import json


def error_usage(error):
    try:
        raw = error.headers.get('X-AI-Usage', '')
        if len(raw) > 2048:
            return {}
        facts = json.loads(raw)
        if not isinstance(facts, dict):
            return {}
        allowed = {'provider','currency','cost','input_tokens','output_tokens','receipt_key'}
        return {k:v for k,v in facts.items() if k in allowed}
    except (AttributeError, TypeError, ValueError):
        return {}
