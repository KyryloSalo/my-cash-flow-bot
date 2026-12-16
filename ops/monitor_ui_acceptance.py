"""Full-project synthetic test runner with an isolated environment and database."""
import os
import sys
from pathlib import Path
root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "admin_service"))
keep = {k: os.environ[k] for k in ("PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "TEMP", "TMP", "USERPROFILE", "APPDATA", "LOCALAPPDATA") if k in os.environ}
os.environ.clear()
os.environ.update(keep)
os.environ.update(DJANGO_SETTINGS_MODULE="config.settings", DJANGO_DEBUG="1", DJANGO_SECRET_KEY="monitor-synthetic-only-not-a-production-secret-key-123456789", DATABASE_URL="postgresql://monitor_synthetic:monitor-synthetic-only@127.0.0.1:55439/monitor_acceptance", REDIS_URL="redis://127.0.0.1:55440/15", ADMIN_NOTIFICATIONS_ENABLED="false", DJANGO_ALLOWED_HOSTS="testserver,localhost,127.0.0.1", DJANGO_SECURE_SSL_REDIRECT="false")
import django
django.setup()
from django.conf import settings
settings.MONITOR_ACCEPTANCE_REAL_REDIS = True
settings.SECURE_SSL_REDIRECT = False
settings.CACHES = {"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}}
from django.test.runner import DiscoverRunner
raise SystemExit(bool(DiscoverRunner(verbosity=2).run_tests(sys.argv[1:] or ["common.tests_monitoring_ui", "common.tests_monitoring"])))
