"""Monitoring only: does not send messages or touch financial tables."""
import time
from celery import shared_task
from common.readiness import QUEUE_KEY, _redis_client


@shared_task(name="common.scheduler_probe", ignore_result=True)
def scheduler_probe():
    _redis_client().set(QUEUE_KEY, str(time.time()), ex=120)


@shared_task(name="common.monitor_collect", ignore_result=True, soft_time_limit=20, time_limit=25)
def monitor_collect():
    from common.monitor_collect import collect
    return collect()


@shared_task(name="common.monitor_deliver", ignore_result=True, soft_time_limit=240, time_limit=270)
def monitor_deliver():
    from common.monitoring import deliver_outbox
    return deliver_outbox()


@shared_task(name="common.monitor_daily_digest", ignore_result=True)
def monitor_daily_digest():
    from common.monitoring import daily_digest
    return daily_digest().pk
