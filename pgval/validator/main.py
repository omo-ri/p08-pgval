"""Offline validation of PGVal runs from a plan and saved Kafka records."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
from pgval.plan import TWO_LEVEL_TOPOLOGY, input_key_field, planned_events
from pgval.validator import two_level, two_level_check
from pgval.validator.records import formatted, read, read_records, timestamp


def check_plan(plan):
    topology = plan['topology']
    if plan['window_ms'] != 60000:
        raise ValueError('Pinned SST uses 60s windows')
    if topology == 'pgval_flink_sst':
        if plan.get('allowed_lateness_ms') != 0 or plan.get('processing_guarantee') not in ('a1', 'e1'):
            raise ValueError('Flink SST requires zero allowed lateness and explicit a1/e1')
    elif topology == 'pgval_kstreams_sst':
        if plan.get('grace_ms') != 2000:
            raise ValueError('Legacy KStreams SST requires 2s grace')
    else:
        raise ValueError('Unsupported topology')
    end = plan['evaluate_until_ms']
    if type(end) is not int or end <= 0 or end % plan['window_ms']:
        raise ValueError('evaluation horizon must be a positive window boundary')


def oracle(events, plan):
    check_plan(plan)
    groups = defaultdict(list)
    seen, last = set(), -1
    for event in events:
        identifier = event['id']
        if type(identifier) is not int or identifier in seen:
            raise ValueError('Unique integer input IDs required; duplicate publication semantics not supported')
        seen.add(identifier)
        time = timestamp(event['timestamp'])
        if time < last or time < 0:
            raise ValueError('This smoke case requires nonnegative monotonic event time')
        last = time
        if not isinstance(event['page'], str):
            raise ValueError('page must be a string')
        if time >= plan['evaluate_until_ms']:
            continue
        start = time // plan['window_ms'] * plan['window_ms']
        groups[(event['page'], start)].append(identifier)
    if last <= plan['evaluate_until_ms'] + plan.get('grace_ms', 0):
        raise ValueError('Need tail event beyond evaluation horizon (plus grace for legacy KStreams); actual watermark/commit completion must be confirmed externally')
    return [dict(page=page, windowStart=formatted(start),
                 windowEnd=formatted(start + plan['window_ms']),
                 clickIds=sorted(ids), updateIds=[])
            for (page, start), ids in sorted(groups.items())]


def identity(row):
    if not isinstance(row['page'], str):
        raise ValueError('page must be a string')
    for field in ('clickIds', 'updateIds'):
        if not isinstance(row[field], list) or any(type(i) is not int for i in row[field]):
            raise ValueError(f'{field} must be a list of integers')
    return row['page'], timestamp(row['windowStart']), timestamp(row['windowEnd'])


def validate(expected, actual, complete, guarantee='e1'):
    if guarantee not in ('a1', 'e1'):
        raise ValueError('Unsupported guarantee')
    exp = {identity(row): row for row in expected}
    groups = defaultdict(list)
    for row in actual:
        groups[identity(row)].append(row)
    issues, correct, missing, extra = [], 0, 0, 0
    duplicate_only_keys = 0
    for key in sorted(exp.keys() | groups.keys()):
        target, rows = exp.get(key), groups[key]
        want = Counter(target['clickIds']) if target else Counter()
        got = Counter(i for row in rows for i in row['clickIds'])
        absent, surplus = want - got, got - want
        missing += sum(absent.values())
        extra += sum(surplus.values())
        errors = []
        if not target:
            errors.append('unexpected_result')
        if target and not rows:
            errors.append('missing_result' if complete else 'pending_result')
        if len(rows) > 1:
            errors.append('duplicate_result')
        if absent:
            errors.append('missing_ids' if complete else 'pending_ids')
        if surplus:
            errors.append('extra_ids')
        if any(row['updateIds'] for row in rows):
            errors.append('unexpected_update_ids_in_sst')
        duplicate_only = (target is not None and len(rows) > 1
                          and all(Counter(row['clickIds']) == want and not row['updateIds'] for row in rows))
        if duplicate_only:
            duplicate_only_keys += 1
        if errors:
            issues.append(dict(result_key=list(key), errors=errors,
                               missing_ids=dict(absent), extra_ids=dict(surplus)))
        else:
            correct += 1
    return dict(status=('pass' if (not issues or (guarantee == 'a1' and len(issues) == duplicate_only_keys)) else 'fail') if complete else 'incomplete',
                processing_guarantee=guarantee,
                strict_output_match=not issues if complete else None,
                permitted_repeated_results=duplicate_only_keys if guarantee == 'a1' else 0,
                expected_results=len(exp), observed_results=len(actual), correct_results=correct,
                correct_result_fraction=correct / len(exp) if exp else None,
                missing_contributions=missing if complete else None, extra_contributions=extra,
                issues=issues,
                limitation='Validates observable SST outputs only; upstream deduplicates IDs inside aggregates. No end-to-end fault or exactly-once proof.')


def _validate_sst(plan, expected, args):
    result = validate(expected, read_records(args.outputs), args.complete, plan.get('processing_guarantee', 'e1'))
    result['late_records'] = None
    if args.late_outputs:
        late = read_records(args.late_outputs)
        result['late_records'] = len(late)
        if late:
            result['issues'].append(dict(errors=['unexpected_late_output'], records=late))
            result['strict_output_match'] = False if args.complete else None
            result['status'] = 'fail' if args.complete else 'incomplete'
    result['scope'] = 'observable main output; no fault execution verification'
    return result


def _validate_two_level(plan, expected, args):
    result = two_level_check.validate(
        expected, read_records(args.minute_stats, 'window_start'), read_records(args.period_status, 'window_start'),
        horizon=plan['evaluate_until_ms'], complete=args.complete, guarantee=plan['processing_guarantee'])
    result['scope'] = 'committed minute_stats and period_status for the evaluated windows'
    return result


def _record_counts(rows):
    return Counter(json.dumps(row, sort_keys=True) for row in rows)


def main(argv=None):
    parser = argparse.ArgumentParser()
    for name in ('plan', 'report'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--outputs', help='SST main output log')
    parser.add_argument('--minute-stats', help='Committed minute_stats records for the two-level topology')
    parser.add_argument('--period-status', help='Committed period_status records for the two-level topology')
    parser.add_argument('--inputs', help='Optional submission log for v2; required for legacy v1')
    parser.add_argument('--observed-inputs', help='Input records read from Kafka; order across partitions is ignored')
    parser.add_argument('--late-outputs', help='lateOutput JSONL; baseline workload expects no late events')
    parser.add_argument('--complete', action='store_true', help='Confirm finalization and collection for all evaluated outputs')
    args = parser.parse_args(argv)
    try:
        plan = read(args.plan)
        if not isinstance(plan, dict):
            raise ValueError('plan must be a JSON object')
        is_two_level = plan.get('topology') == TWO_LEVEL_TOPOLOGY
        version = plan.get('schema_version', 1)
        if version == 2:
            inputs = planned_events(plan)
        elif version == 1 and args.inputs and not is_two_level:
            inputs = read_records(args.inputs)
        else:
            raise ValueError('Unsupported plan version or missing --inputs for legacy v1')
        key_field = input_key_field(plan) if version == 2 else 'page'
        if version == 2 and args.inputs and _record_counts(inputs) != _record_counts(read_records(args.inputs, key_field)):
            raise ValueError('Submission log differs from planned publications')
        if args.observed_inputs:
            observed = read_records(args.observed_inputs, key_field)
            if _record_counts(inputs) != _record_counts(observed):
                raise ValueError('Broker-observed input differs from submitted input; reconcile delivery before evaluating application output')
        if is_two_level:
            if not (args.minute_stats and args.period_status) or args.outputs or args.late_outputs:
                raise ValueError('two-level outputs require --minute-stats and --period-status')
            expected = two_level.aggregate_requests(plan, inputs)
        else:
            if not args.outputs or args.minute_stats or args.period_status:
                raise ValueError('SST requires --outputs and optionally --late-outputs')
            expected = oracle(inputs, plan)
    except (ValueError, KeyError, TypeError, OSError, OverflowError) as error:
        result = dict(status='invalid_input', error=str(error))
    else:
        try:
            evaluate = _validate_two_level if is_two_level else _validate_sst
            result = evaluate(plan, expected, args)
        except OSError as error:
            result = dict(status='incomplete', issues=[dict(error='unavailable_output_log', detail=str(error))])
        except (ValueError, KeyError, TypeError, OverflowError) as error:
            result = dict(status='fail' if args.complete else 'incomplete',
                          strict_output_match=False if args.complete else None,
                          issues=[dict(error='malformed_application_output', detail=str(error))])
        result['fault_execution'] = ('unspecified_legacy_plan' if version == 1 else
                                     'not_checked' if any(a.get('type') == 'fault' for a in plan['actions']) else 'not_requested')
        result['sources'] = dict(plan=args.plan, inputs=args.inputs, observed_inputs=args.observed_inputs)
        if is_two_level:
            result['sources'].update(minute_stats=args.minute_stats, period_status=args.period_status)
        else:
            result['sources'].update(outputs=args.outputs, late_outputs=args.late_outputs)
    Path(args.report).write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result))
    return 0 if result['status'] == 'pass' else 1

if __name__ == '__main__':
    raise SystemExit(main())
