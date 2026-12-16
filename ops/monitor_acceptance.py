"""Minimal isolated monitoring runner: synthetic SQLite or explicit disposable PostgreSQL."""
import os
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "admin_service"))
from django.conf import settings
DB = {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}
if os.environ.get("MONITOR_TEST_POSTGRES") == "1":
    DB = {"ENGINE": "django.db.backends.postgresql", "NAME": "monitor_acceptance", "USER": "monitor_synthetic", "PASSWORD": "monitor-synthetic-only", "HOST": "127.0.0.1", "PORT": "55439"}
settings.configure(SECRET_KEY="monitor-synthetic-only", USE_TZ=True, TIME_ZONE="Europe/Kyiv", INSTALLED_APPS=["django.contrib.auth", "django.contrib.contenttypes", "common", "admin_notifications"], DATABASES={"default": DB}, DEFAULT_AUTO_FIELD="django.db.models.BigAutoField", TEMPLATES=[{"BACKEND": "django.template.backends.django.DjangoTemplates", "DIRS": [str(Path(__file__).resolve().parents[1] / "admin_service/templates")], "APP_DIRS": True}], ADMIN_NOTIFICATIONS_ENABLED=True, TELEGRAM_BOT_TOKEN="synthetic-never-sent", ADMIN_TELEGRAM_IDS=[91001], REDIS_URL="redis://127.0.0.1:1/15")
import django
django.setup()
from django.test.runner import DiscoverRunner
raise SystemExit(bool(DiscoverRunner(verbosity=2).run_tests(sys.argv[1:] or ["common.tests_monitoring"])))
