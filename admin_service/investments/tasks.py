"""Durable investment report tasks, discovered by the existing Celery app."""
from celery import shared_task


@shared_task(name="investments.build_report", acks_late=True, reject_on_worker_lost=True)
def build_report(job_id):
    from .report_jobs import execute
    return execute(job_id)


@shared_task(name="investments.recover_reports")
def recover_reports():
    from .report_jobs import recover
    return recover()
