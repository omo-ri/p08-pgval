"""Independent reference results for the two-level request topology."""
from collections import Counter, defaultdict

from pgval.plan import TWO_LEVEL_TOPOLOGY, planned_events
from .period_alert import PeriodAlert
from .records import timestamp

MINUTE_MS = 60_000
PERIOD_MS = 600_000


def _check_plan(plan):
    if plan['schema_version'] != 2 or plan['topology'] != TWO_LEVEL_TOPOLOGY:
        raise ValueError(f'expected a v2 {TWO_LEVEL_TOPOLOGY} plan')
    if plan['input']['topic'] != 'request':
        raise ValueError('the two-level input topic must be request')
    for field, required in (('window_ms', MINUTE_MS), ('period_ms', PERIOD_MS), ('allowed_lateness_ms', 0)):
        if type(plan.get(field)) is not int or plan[field] != required:
            raise ValueError(f'{field} must be {required}')
    if plan.get('processing_guarantee') not in ('a1', 'e1'):
        raise ValueError('processing_guarantee must be a1 or e1')
    horizon = plan.get('evaluate_until_ms')
    if type(horizon) is not int or horizon <= 0 or horizon % PERIOD_MS:
        raise ValueError('evaluate_until_ms must be a positive 10-minute boundary in epoch milliseconds')


def _nearest_rank(sorted_times, percent):
    rank = (percent * len(sorted_times) + 99) // 100
    return sorted_times[rank - 1]


def _minute_stats(start, requests):
    times = sorted(request['response_time'] for request in requests)
    total = sum(times)
    return dict(window_start=start,
                status_counts=dict(Counter(str(request['error_code']) for request in requests)),
                response_time_sum=total, avg_response_time=total / len(times),
                p95_response_time=_nearest_rank(times, 95), p99_response_time=_nearest_rank(times, 99),
                request_ids=sorted(request['id'] for request in requests))


def _period_status(start, minutes, alert):
    failed, level = alert.evaluate(minutes)
    total = sum(minute['response_time_sum'] for minute in minutes)
    count = sum(len(minute['request_ids']) for minute in minutes)
    return dict(window_start=start, failed_minute_count=failed, alert_level=level, avg_response_time=total / count,
                max_p99_response_time=max(minute['p99_response_time'] for minute in minutes),
                minute_windows=[minute['window_start'] for minute in minutes])


def aggregate_requests(plan, requests):
    """Aggregate the publications extracted by planned_events, including planned tail windows."""
    _check_plan(plan)
    alert = PeriodAlert.from_plan(plan)
    by_minute = defaultdict(list)
    seen = set()
    previous_ms = -1
    for request in requests:
        identifier = request['id']
        if identifier in seen:
            raise ValueError(f'duplicate request id: {identifier}')
        seen.add(identifier)
        time_ms = timestamp(request['timestamp'])
        if time_ms < 0 or time_ms < previous_ms:
            raise ValueError(f'request {identifier}: expected nonnegative, monotonic event time')
        previous_ms = time_ms
        by_minute[time_ms // MINUTE_MS * MINUTE_MS].append(request)

    minutes = [_minute_stats(start, by_minute[start]) for start in sorted(by_minute)]
    by_period = defaultdict(list)
    for minute in minutes:
        start = minute['window_start'] // PERIOD_MS * PERIOD_MS
        by_period[start].append(minute)
    periods = [_period_status(start, group, alert) for start, group in by_period.items()]
    return {'minute_stats': minutes, 'period_status': periods}


def oracle(plan):
    """Compute both reference streams solely from a self-contained action plan."""
    return aggregate_requests(plan, planned_events(plan))
