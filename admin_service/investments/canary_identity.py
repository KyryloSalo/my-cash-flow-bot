"""Stable server-side binding for the manually approved Telegram OIDC identity."""
import json

from django.utils.crypto import salted_hmac


def identity_seal(identity):
    material = json.dumps([identity.pk, identity.telegram_user_id, identity.provider, identity.subject],
                          separators=(',', ':'))
    return salted_hmac('investments.canary.identity.v1', material, algorithm='sha256').hexdigest()


def activation_binding(identities, digest):
    material = ':'.join([*(identity_seal(identity) for identity in identities), digest])
    return salted_hmac('investments.canary.cohort.v1', material, algorithm='sha256').hexdigest()
