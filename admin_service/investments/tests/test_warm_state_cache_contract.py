"""Portable, isolated cache contract tests (no database or provider network)."""
import importlib.util
from pathlib import Path
import unittest

PATH = Path(__file__).resolve().parents[1] / "state_cache.py"

class WarmStateCacheTests(unittest.TestCase):
    def test_warm_read_builds_only_once(self):
        self.assertTrue(PATH.exists(), "warm projection cache is not implemented")
        spec = importlib.util.spec_from_file_location("warm_state_contract", PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cache = module.WarmStateCache()
        calls = []
        for _ in range(3):
            self.assertEqual(cache.get("actor:scope:revision", lambda: calls.append(1) or {"ok": True}, lambda: None), {"ok": True})
        self.assertEqual(len(calls), 1)

    def cache(self, **kwargs):
        spec = importlib.util.spec_from_file_location("warm_state_contract", PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module, module.WarmStateCache(**kwargs)

    def test_ttl_expiry_and_slow_build_use_start_time(self):
        now = [0]
        module, cache = self.cache(clock=lambda: now[0])
        calls = []
        build = lambda: calls.append(1) or {"version": len(calls)}
        self.assertEqual(cache.get("key", build, lambda: None)["version"], 1)
        now[0] = module.TTL_SECONDS - .001
        self.assertEqual(cache.get("key", build, lambda: None)["version"], 1)
        now[0] = module.TTL_SECONDS
        self.assertEqual(cache.get("key", build, lambda: None)["version"], 2)
        def slow():
            now[0] += module.TTL_SECONDS
            return {"ok": True}
        cache.get("slow", slow, lambda: None)
        self.assertNotIn("slow", cache.entries)

    def test_bounded_memory_and_pending_rates_not_cached(self):
        module, cache = self.cache()
        for key in range(module.MAX_ENTRIES + 3):
            cache.get(key, lambda: {"ok": True}, lambda: None)
        self.assertEqual(len(cache.entries), module.MAX_ENTRIES)
        cache.get("oversize", lambda: {"blob": "x" * module.MAX_PAYLOAD_BYTES}, lambda: None)
        self.assertNotIn("oversize", cache.entries)
        cache.get("pending", lambda: {"warnings": [{"code": "missing_rate"}]}, lambda: None)
        self.assertNotIn("pending", cache.entries)

    def test_concurrent_reads_one_producer_and_no_mutable_sharing(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading
        import time
        module, cache = self.cache()
        calls = []
        barrier = threading.Barrier(8)
        def build():
            calls.append(1)
            time.sleep(.02)
            return {"rows": ["unchanged"]}
        def read(_):
            barrier.wait(timeout=3)
            return cache.get("same", build, lambda: None)
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(read, range(8)))
        self.assertEqual(len(calls), 1)
        results[0]["rows"].append("mutation")
        self.assertEqual(cache.get("same", build, lambda: None), {"rows": ["unchanged"]})

    def test_validator_runs_on_hit_and_after_build(self):
        module, cache = self.cache()
        cache.get("key", lambda: {"secret": True}, lambda: None)
        def revoked():
            raise PermissionError("revoked")
        with self.assertRaises(PermissionError):
            cache.get("key", lambda: self.fail("warm builder invoked"), revoked)
        checks = []
        def changed():
            checks.append(1)
            if len(checks) == 3:
                revoked()
        with self.assertRaises(PermissionError):
            cache.get("changed", lambda: {"secret": True}, changed)
        self.assertNotIn("changed", cache.entries)


    def test_warm_hit_not_blocked_by_unrelated_cold_provider(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading
        module, cache = self.cache()
        cache.get("warm", lambda: {"ok": True}, lambda: None)
        started, release = threading.Event(), threading.Event()
        def build():
            started.set()
            release.wait(timeout=3)
            return {"cold": True}
        with ThreadPoolExecutor(max_workers=2) as pool:
            cold = pool.submit(cache.get, "cold", build, lambda: None)
            self.assertTrue(started.wait(timeout=2))
            warm = pool.submit(cache.get, "warm", lambda: self.fail("warm build"), lambda: None)
            try:
                self.assertEqual(warm.result(timeout=.3), {"ok": True})
            finally:
                release.set()
            cold.result(timeout=2)

    def test_producer_exception_not_cached(self):
        module, cache = self.cache()
        def failed():
            raise OSError("offline")
        with self.assertRaises(OSError):
            cache.get("key", failed, lambda: None)
        self.assertEqual(cache.get("key", lambda: {"ok": True}, lambda: None), {"ok": True})
