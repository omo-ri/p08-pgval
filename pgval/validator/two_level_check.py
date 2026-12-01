"""Compare committed minute and period records with the two reference streams."""
from collections import Counter, defaultdict
import math


def _members(row, field):
    values = row.get(field)
    if isinstance(values, list) and all(type(value) is int for value in values):
        return Counter(values)
    return None


def _matches(field, expected, actual):
    if field == 'avg_response_time':
        return type(actual) in (int, float) and math.isclose(expected, actual, rel_tol=1e-12, abs_tol=1e-9)
    if field == 'status_counts':
        return (isinstance(actual, dict) and all(type(n) is int for n in actual.values())
                and actual == expected)
    return type(actual) is type(expected) and actual == expected


def _window_issue(start, expected, records, member_field, complete, guarantee):
    wanted = Counter(expected[member_field]) if expected else Counter()
    observed = Counter()
    differences = []
    for record_number, row in records:
        fields = {}
        members = _members(row, member_field)
        if members is None:
            fields[member_field] = {'expected': 'list of integers', 'actual': row.get(member_field)}
        else:
            observed.update(members)
            if expected and members != wanted:
                fields[member_field] = {'missing': dict(wanted - members), 'extra': dict(members - wanted)}
        if expected:
            for field, value in expected.items():
                if field not in ('window_start', member_field) and not _matches(field, value, row.get(field)):
                    fields[field] = {'expected': value, 'actual': row.get(field)}
        if fields:
            differences.append({'record': record_number, 'fields': fields})

    errors = []
    if expected is None:
        errors.append('unexpected_result')
    elif not records:
        errors.append('missing_result' if complete else 'pending_result')
    if len(records) > 1:
        errors.append('duplicate_result')
    if differences:
        errors.append('wrong_result')
    if not errors:
        return None

    # All other fields already match exactly, up to the order of the members.
    if errors == ['duplicate_result']:
        means = {row['avg_response_time'] for _, row in records}
        if len(means) != 1:
            errors.append('conflicting_repeated_means')
    permitted = guarantee == 'a1' and errors == ['duplicate_result']
    return dict(window_start=start, errors=errors, differences=differences,
                missing=dict(wanted - observed), extra=dict(observed - wanted), permitted_repeat=permitted)


def _status(complete, passed):
    if not complete:
        return 'incomplete'
    return 'pass' if passed else 'fail'


def _check_level(expected, actual, member_field, horizon, complete, guarantee):
    targets = {row['window_start']: row for row in expected if row['window_start'] < horizon}
    tail_members = {row['window_start']: set(row[member_field]) for row in expected if row['window_start'] >= horizon}
    groups = defaultdict(list)
    issues = []
    ignored_tail = 0
    for number, row in enumerate(actual, 1):
        start = row.get('window_start')
        if type(start) is not int:
            issues.append(dict(record=number, window_start=start, errors=['invalid_window_start'],
                               missing={}, extra=dict(_members(row, member_field) or {}), permitted_repeat=False))
        elif start in tail_members:
            members = _members(row, member_field)
            if members is None:
                errors, extra = ['invalid_tail_members'], {}
            else:
                extra = {key: count for key, count in members.items() if key not in tail_members[start]}
                if not extra:
                    ignored_tail += 1
                    continue
                errors = ['unexpected_tail_contributions']
            issues.append(dict(record=number, window_start=start, errors=errors,
                               missing={}, extra=extra, permitted_repeat=False))
        else:
            groups[start].append((number, row))

    correct = permitted_repeats = 0
    for start in sorted(targets.keys() | groups.keys()):
        records = groups.get(start, [])
        issue = _window_issue(start, targets.get(start), records, member_field, complete, guarantee)
        if issue is None:
            correct += 1
        else:
            issues.append(issue)
            if issue['permitted_repeat']:
                permitted_repeats += len(records) - 1

    passed = all(issue['permitted_repeat'] for issue in issues)
    return {
        'status': _status(complete, passed),
        'strict_output_match': not issues if complete else None,
        'expected_results': len(targets),
        'observed_results': len(actual) - ignored_tail,
        'ignored_tail_results': ignored_tail,
        'correct_results': correct,
        'correct_result_fraction': correct / len(targets) if targets else None,
        'permitted_repeated_results': permitted_repeats,
        'missing_contributions': sum(sum(i['missing'].values()) for i in issues) if complete else None,
        'extra_contributions': sum(sum(i['extra'].values()) for i in issues),
        'issues': issues,
    }


def validate(expected, minute_stats, period_status, *, horizon, complete, guarantee):
    if guarantee not in ('a1', 'e1'):
        raise ValueError('processing_guarantee must be a1 or e1')
    levels = {
        'minute_stats': _check_level(expected['minute_stats'], minute_stats, 'request_ids',
                                     horizon, complete, guarantee),
        'period_status': _check_level(expected['period_status'], period_status, 'minute_windows',
                                      horizon, complete, guarantee),
    }
    passed = all(level['status'] == 'pass' for level in levels.values())
    return dict(status=_status(complete, passed), processing_guarantee=guarantee, levels=levels)
