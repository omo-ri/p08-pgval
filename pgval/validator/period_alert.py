"""Evaluate a plan's alert on the minute_stats records of one period."""
from collections.abc import Callable
from dataclasses import dataclass
import math
import operator
import re


_COMPARISONS = {
    '<': operator.lt, '<=': operator.le, '==': operator.eq,
    '!=': operator.ne, '>=': operator.ge, '>': operator.gt,
}


def _metric_reader(name):
    if name in ('avg_response_time', 'p95_response_time', 'p99_response_time', 'response_time_sum'):
        return operator.itemgetter(name)
    if name == 'request_count':
        return lambda minute: len(minute['request_ids'])
    if isinstance(name, str) and name.startswith('status_counts.'):
        code = name.removeprefix('status_counts.')
        if re.fullmatch(r'[1-5][0-9]{2}', code):
            return lambda minute: minute['status_counts'].get(code, 0)
        if re.fullmatch(r'[1-5]xx', code):
            lower = int(code[0]) * 100
            return lambda minute: sum(count for key, count in minute['status_counts'].items()
                                      if lower <= int(key) < lower + 100)
    raise ValueError(f'unknown minute metric in alert.condition: {name!r}')


def _minute_condition(rule):
    if not isinstance(rule, dict):
        raise ValueError('alert.condition must be a comparison or an all/any group')
    if rule.keys() in ({'all'}, {'any'}):
        kind, children = next(iter(rule.items()))
        if not isinstance(children, list) or not children:
            raise ValueError(f'alert.condition.{kind} requires a nonempty list of conditions')
        conditions = [_minute_condition(child) for child in children]
        combine = all if kind == 'all' else any
        return lambda minute: combine(condition(minute) for condition in conditions)
    if rule.keys() != {'metric', 'op', 'value'}:
        raise ValueError('expected metric, op and value in an alert.condition comparison')
    metric = _metric_reader(rule['metric'])
    op = rule['op']
    if not isinstance(op, str) or op not in _COMPARISONS:
        raise ValueError(f'unknown comparison operator in alert.condition: {op!r}')
    value = rule['value']
    if type(value) not in (int, float) or (type(value) is float and not math.isfinite(value)):
        raise ValueError('alert.condition.value must be a finite number')
    compare = _COMPARISONS[op]
    return lambda minute: compare(metric(minute), value)


@dataclass(frozen=True)
class PeriodAlert:
    condition: Callable[[dict], bool]
    m: int
    n: int

    @classmethod
    def from_plan(cls, plan):
        if 'thresholds' in plan:
            raise ValueError('replace draft thresholds with alert.condition, alert.m (warn) and alert.n (crit)')
        alert = plan.get('alert')
        if not isinstance(alert, dict) or alert.keys() != {'condition', 'm', 'n'}:
            raise ValueError('two-level plan requires alert.condition, alert.m and alert.n')
        m, n = alert['m'], alert['n']
        if type(m) is not int or type(n) is not int or not 0 <= m <= n:
            raise ValueError('alert thresholds must be integers with 0 <= m (warn) <= n (crit)')
        return cls(_minute_condition(alert['condition']), m, n)

    def evaluate(self, minutes):
        failed = sum(not self.condition(minute) for minute in minutes)
        if failed >= self.n:
            return failed, 'crit'
        if failed >= self.m:
            return failed, 'warn'
        return failed, 'ok'
