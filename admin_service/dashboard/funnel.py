from __future__ import annotations

from typing import Iterable, Mapping

from django.db import connection
from django.db.models import Case, CharField, F, Q, Value, When
from miniapp.models import AcquisitionSession
from users.traffic import funnel_excluded_telegram_ids, production_canary_exclusion_q


PWA_FUNNEL_STAGES = (
    ("landing_view", "Перегляд лендингу"),
    ("landing_primary_cta_click", "Натиснули основну кнопку"),
    ("auth_success", "Успішний вхід"),
)


def _percent(numerator: int, denominator: int) -> float | None:
    if denominator <= 0:
        return None
    return round(numerator * 100 / denominator, 1)


def build_stage_rows(
    *,
    cohort_session_ids: Iterable[object],
    stage_session_ids: Mapping[str, Iterable[object]],
) -> list[dict[str, object]]:
    cohort = set(cohort_session_ids)
    reached = cohort.copy()
    counts = []
    for event_name, _ in PWA_FUNNEL_STAGES:
        reached &= set(stage_session_ids.get(event_name, ()))
        counts.append(len(reached))
    return _stage_counts(counts)


def _stage_counts(counts):
    # No-landing sessions are not part of the landing conversion denominator.
    total = counts[0]
    rows = []
    previous = total
    for (event_name, label), value in zip(PWA_FUNNEL_STAGES, counts, strict=True):
        rows.append(
            {
                "event_name": event_name,
                "label": label,
                "value": value,
                "overall_percent": _percent(value, total),
                "previous_percent": _percent(value, previous),
            }
        )
        previous = value
    return rows


def build_pwa_funnel_report_from_rows(
    *,
    session_rows: Iterable[Mapping[str, object]],
    event_rows: Iterable[Mapping[str, object]],
    include_test_users: bool,
    excluded_telegram_ids: set[int],
) -> dict[str, object]:
    sessions = list(session_rows)
    included: list[Mapping[str, object]] = []
    excluded_automation = 0
    excluded_internal = 0
    for session in sessions:
        if session.get("automation_status") == "automated":
            excluded_automation += 1
            continue
        if bool(session.get("canary_owned")):
            excluded_internal += 1
            continue
        user_id = session.get("user_id")
        internal = bool(session.get("is_test_user")) or user_id in excluded_telegram_ids
        if internal and not include_test_users:
            excluded_internal += 1
            continue
        included.append(session)

    cohort_ids = {session["id"] for session in included}
    stage_session_ids: dict[str, set[object]] = {
        event_name: set() for event_name, _label in PWA_FUNNEL_STAGES
    }
    ordered_events = sorted(event_rows, key=lambda e: (e.get("recorded_at") is None, e.get("recorded_at") or 0, e.get('id', 0)))
    authenticated = set()
    next_stage = {sid: 0 for sid in cohort_ids}
    for event in ordered_events:
        event_name = str(event.get("event_name") or "")
        session_id = event.get("acquisition_session_id")
        if event_name == 'auth_success':
            if event.get('source', 'server') != 'server':
                continue
            if session_id in cohort_ids:
                authenticated.add(session_id)
        position = next_stage.get(session_id, len(PWA_FUNNEL_STAGES))
        if position < len(PWA_FUNNEL_STAGES) and event_name == PWA_FUNNEL_STAGES[position][0]:
            stage_session_ids[event_name].add(session_id)
            next_stage[session_id] += 1

    return {
        "cohort_sessions": len(cohort_ids),
        "direct_auth_sessions": len(authenticated - stage_session_ids['landing_view']),
        "anonymous_unclassified": sum(session.get("user_id") is None for session in included),
        "excluded_internal": excluded_internal,
        "excluded_automation": excluded_automation,
        "stages": build_stage_rows(
            cohort_session_ids=cohort_ids,
            stage_session_ids=stage_session_ids,
        ),
    }


def funnel_statement(*, start_at, end_at, include_test_users):
    internal = Q(canary_owned=True) | production_canary_exclusion_q('user__')
    if not include_test_users:
        internal |= Q(user__admin_state__is_test_user=True) | Q(user_id__in=funnel_excluded_telegram_ids())
    sessions = AcquisitionSession.objects.filter(created_at__gte=start_at, created_at__lt=end_at).order_by().values(
        'id', person=F('user_id'), category=Case(
            When(automation_status='automated', then=Value('automation')),
            When(internal, then=Value('internal')),
            default=Value('included'), output_field=CharField(),
        ),
    )
    source, values = sessions.query.sql_with_params()
    # Each indexed lookup finds at most one next event. Ties use the model's
    # recorded_at/id order. An absent predecessor cannot match the next stage.
    joins, counts, params = [], [], list(values)
    for i, (name, _) in enumerate(PWA_FUNNEL_STAGES):
        after = '' if not i else f'AND (e.recorded_at,e.id) > (s{i-1}.recorded_at,s{i-1}.id)'
        server_only = "AND e.source = 'server'" if name == 'auth_success' else ''
        joins.append(f'''LEFT JOIN LATERAL (
            SELECT e.recorded_at, e.id FROM funnel_events e
            WHERE a.category = 'included' AND e.acquisition_session_id = a.id
              AND e.event_name = %s AND e.recorded_at < %s {after} {server_only}
            ORDER BY e.recorded_at, e.id LIMIT 1
        ) s{i} ON true''')
        counts.append(f'count(s{i}.id)')
        params.extend((name, end_at))
    joins.append('''LEFT JOIN LATERAL (
        SELECT e.id FROM funnel_events e
        WHERE a.category = 'included' AND s0.id IS NULL AND e.acquisition_session_id = a.id
          AND e.event_name = %s AND e.source = 'server' AND e.recorded_at < %s
        LIMIT 1
    ) direct_auth ON true''')
    params.extend(('auth_success', end_at))
    sql = '''WITH cohort AS MATERIALIZED (''' + source + ''')
        SELECT count(*) FILTER (WHERE category='included'),
               count(*) FILTER (WHERE category='included' AND person IS NULL),
               count(*) FILTER (WHERE category='internal'),
               count(*) FILTER (WHERE category='automation'),
               count(direct_auth.id),
        ''' + ', '.join(counts) + ' FROM cohort a ' + ' '.join(joins)
    return sql, params


def build_pwa_funnel_report(*, start_at, end_at, include_test_users: bool) -> dict[str, object]:
    query, params = funnel_statement(start_at=start_at, end_at=end_at, include_test_users=include_test_users)
    with connection.cursor() as cursor:
        cursor.execute(query, params)
        total, anonymous, internal, automation, direct, *counts = cursor.fetchone()
    return dict(cohort_sessions=total, anonymous_unclassified=anonymous,
                excluded_internal=internal, excluded_automation=automation,
                direct_auth_sessions=direct, stages=_stage_counts(counts))
