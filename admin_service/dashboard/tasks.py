from celery import shared_task


@shared_task(name='dashboard.capture_recurring', ignore_result=True)
def capture_recurring():
    from dashboard.recurring import capture_snapshot
    return capture_snapshot().pk


@shared_task(name='dashboard.refresh_activity_overview', ignore_result=True)
def refresh_activity_overview():
    from dashboard.activity import publish_overview
    publish_overview()
