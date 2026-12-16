from __future__ import annotations

import os

from celery import Celery
from celery.signals import before_task_publish, task_retry
from common.monitor_metrics import count_retry, stamp_enqueue


os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

app = Celery("admin_service")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()
before_task_publish.connect(stamp_enqueue)
task_retry.connect(count_retry)
