"""Account-generation binding and normal, server-tracked Telegram sessions."""
import json

from django.db.models import F, Q
from django.utils import timezone
from django.utils.crypto import salted_hmac

from miniapp.auth import BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE
from miniapp.telegram_oidc import TELEGRAM_OIDC_AUTH_MODE
from users.models import UserAuthIdentity, UserAuthSession


ORDINARY_AUTH_MODES = (BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE, TELEGRAM_OIDC_AUTH_MODE)


def ordinary_sessions():
    """Never admit dev/unknown/billing-only or orphaned OIDC sessions."""
    linked = Q(identity__telegram_user_id=F('telegram_user_id')) & ~Q(identity__subject='')
    return UserAuthSession.objects.filter(revoked_at__isnull=True, expires_at__gt=timezone.now(),
                                          created_at__gte=F('telegram_user__created_at')).filter(
        Q(auth_mode=BROWSER_AUTH_MODE, identity_id__isnull=True)
        | Q(auth_mode=TELEGRAM_AUTH_MODE, identity_id__isnull=True)
        | (Q(auth_mode=TELEGRAM_AUTH_MODE, identity__provider=UserAuthIdentity.Provider.TELEGRAM_MINIAPP) & linked)
        | (Q(auth_mode=TELEGRAM_OIDC_AUTH_MODE, identity__provider=UserAuthIdentity.Provider.TELEGRAM_OIDC) & linked)
    )


def account_seal(user):
    material = json.dumps([user.pk, user.created_at.isoformat()], separators=(',', ':'))
    return salted_hmac('investments.canary.account.v1', material, algorithm='sha256').hexdigest()


def identity_seal(identity):
    material = json.dumps([identity.pk, identity.telegram_user_id, identity.provider, identity.subject],
                          separators=(',', ':'))
    return salted_hmac('investments.canary.identity.v1', material, algorithm='sha256').hexdigest()


def activation_binding(accounts, digest):
    material = ':'.join([*(account_seal(account) for account in accounts), digest])
    return salted_hmac('investments.canary.cohort.v2', material, algorithm='sha256').hexdigest()
