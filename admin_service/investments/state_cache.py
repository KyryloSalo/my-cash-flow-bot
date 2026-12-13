"""Disposable, per-process valuation overlay cache; never an authorization cache.

The base service still reads live ledger account visibility and import permissions
on every request. Hashing that entire projection prevents hiding changes outside
investment revision (e.g. independently maintained ledger cash). Tax/write/export
paths never call this module. Refresh query flags intentionally do not bypass the
30-second quote cooldown; provider caches keep their own freshness policy.
"""
from collections import OrderedDict
from datetime import date
import hashlib
import json
import zlib
from threading import RLock
from time import monotonic

from django.core.serializers.json import DjangoJSONEncoder

TTL_SECONDS = 30
MAX_ENTRIES = 8
MAX_PAYLOAD_BYTES = 4 * 1024 * 1024  # Stored compressed bytes per entry.
MAX_RAW_BYTES = 8 * 1024 * 1024  # Bound decoded bytes on admission AND reads.


class WarmStateCache:
    def __init__(self, *, clock=monotonic):
        self.clock = clock
        self.entries = OrderedDict()
        self.lock = RLock()
        # Fixed stripes bound synchronization memory regardless of session count.
        self.producers = tuple(RLock() for _ in range(16))

    def _read(self, key):
        with self.lock:
            now = self.clock()
            for expired in [k for k, (until, _) in self.entries.items() if until <= now]:
                del self.entries[expired]
            entry = self.entries.get(key)
        if entry is None:
            return None
        try:
            payload = entry[1]
            if not isinstance(payload, bytes) or len(payload) > MAX_PAYLOAD_BYTES:
                raise ValueError("invalid cache representation")
            decoder = zlib.decompressobj()
            raw = decoder.decompress(payload, MAX_RAW_BYTES + 1)
            if len(raw) > MAX_RAW_BYTES or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
                raise ValueError("invalid cache stream")
            result = json.loads(raw)
            if not isinstance(result, dict):
                raise ValueError("invalid cache state")
            return result
        except (ValueError, zlib.error, UnicodeError):
            # A damaged disposable entry is a miss, never a private-data response.
            # Do not remove a replacement admitted concurrently for this key.
            with self.lock:
                if self.entries.get(key) is entry:
                    del self.entries[key]
            return None

    def get(self, key, build, validate):
        validate()
        result = self._read(key)
        if result is not None:
            validate()
            return result
        # Unrelated warm hits never wait for a cold provider. Double-check after
        # acquiring a stripe so simultaneous requests have one producer per key.
        with self.producers[hash(key) % len(self.producers)]:
            validate()
            result = self._read(key)
            if result is not None:
                validate()
                return result
            now = self.clock()
            result = build()
            validate()
            encoded = json.dumps(result, cls=DjangoJSONEncoder, separators=(",", ":")).encode()
            pending = any(row.get("code") == "missing_rate" for row in result.get("warnings", []))
            compressed = zlib.compress(encoded, level=1) if not pending and len(encoded) <= MAX_RAW_BYTES else None
            # Count provider and compression time against freshness, never extend TTL.
            if compressed is not None and len(compressed) <= MAX_PAYLOAD_BYTES and self.clock() < now + TTL_SECONDS:
                with self.lock:
                    self.entries[key] = (now + TTL_SECONDS, compressed)
                    while len(self.entries) > MAX_ENTRIES:
                        self.entries.popitem(last=False)
            return result


warm_cache = WarmStateCache()


def warm_state(request, actor, family_id, *, state_service):
    from . import services
    from .money import DomainError

    session_key = getattr(getattr(request, "session", None), "session_key", None)
    identity = getattr(actor, "created_at", None)
    if not session_key or identity is None:
        # Keep the original uncached-overlay path for non-session/internal callers.
        # The service itself remains responsible for live access checks.
        return services.market_valuations(state_service.state(actor.pk, family_id=family_id, cached=True))

    scope = services._scope(actor.pk, family_id)
    services._assert_access(scope, actor.pk, family_id)
    projection = state_service.state(actor.pk, family_id=family_id, cached=True)
    if projection.get("revision") != scope.revision:
        raise DomainError("revision_conflict", "The history changed. Refresh again.")

    def validate():
        # Resolve selection (including ContextVar demo selection), family membership
        # and revision again, including after waiting for a cold producer.
        current = services._scope(actor.pk, family_id)
        services._assert_access(current, actor.pk, family_id)
        if current.pk != scope.pk or current.revision != scope.revision:
            raise DomainError("revision_conflict", "The history changed. Refresh again.")

    raw_key = json.dumps([str(actor.pk), str(identity), session_key, str(scope.pk),
                          family_id, scope.revision, date.today().isoformat(), projection],
                         cls=DjangoJSONEncoder, sort_keys=True, separators=(",", ":"))
    key = hashlib.sha256(raw_key.encode()).hexdigest()
    return warm_cache.get(key, lambda: services.market_valuations(projection), validate)
