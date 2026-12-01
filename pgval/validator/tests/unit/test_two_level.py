import contextlib
from copy import deepcopy
import io
import json
from pathlib import Path
import tempfile
import unittest

from pgval.plan import planned_events
from pgval.validator.main import main
from pgval.validator.records import read, read_records
from pgval.validator.two_level import oracle
from pgval.validator.two_level_check import validate

EXAMPLE = Path(__file__).resolve().parents[2] / 'examples' / 'two-level'


class TwoLevelTests(unittest.TestCase):
    def setUp(self):
        self.plan = read(EXAMPLE / 'plan.json')
        self.expected = oracle(self.plan)
        self.minutes = read_records(EXAMPLE / 'minute_stats.jsonl')
        self.periods = read_records(EXAMPLE / 'period_status.jsonl')
        self.horizon = self.plan['evaluate_until_ms']

    def check(self, complete=True, guarantee='e1'):
        return validate(self.expected, self.minutes, self.periods, horizon=self.horizon,
                        complete=complete, guarantee=guarantee)

    def test_oracle_matches_hand_calculated_windows(self):
        for topic, manual in (('minute_stats', self.minutes), ('period_status', self.periods)):
            measured = [row for row in self.expected[topic] if row['window_start'] < self.horizon]
            self.assertEqual(measured, manual)
        self.minutes.reverse()
        self.minutes[-1]['request_ids'].reverse()
        self.periods[0]['minute_windows'].reverse()
        report = self.check()
        self.assertEqual(report['status'], 'pass')
        self.assertEqual(report['levels']['minute_stats']['correct_results'], 4)
        self.assertEqual(report['levels']['period_status']['correct_results'], 2)

    def test_nearest_rank_for_distinct_percentiles_and_nonzero_epoch(self):
        self.plan['actions'] = self.plan['actions'][:1]
        self.plan['actions'][0]['events'] = [
            dict(id=i, timestamp='2026-01-01T00:01:00.000', error_code=200, response_time=i)
            for i in range(100, 0, -1)]
        self.plan['evaluate_until_ms'] = 1_767_226_200_000
        expected = oracle(self.plan)
        minute, = expected['minute_stats']
        period, = expected['period_status']
        self.assertEqual(minute['window_start'], 1_767_225_660_000)
        self.assertEqual((minute['p95_response_time'], minute['p99_response_time']), (95, 99))
        self.assertEqual((period['window_start'], period['max_p99_response_time']), (1_767_225_600_000, 99))

    def test_period_reference_is_independent_of_observed_minutes(self):
        # Drop a minute that failed the condition and recalculate the downstream record.
        del self.minutes[2]
        self.periods[0].update(failed_minute_count=1, alert_level='warn', avg_response_time=25, max_p99_response_time=40,
                               minute_windows=[0, 60_000])
        report = self.check()
        self.assertEqual(report['status'], 'fail')
        self.assertEqual(report['levels']['minute_stats']['missing_contributions'], 3)
        period = report['levels']['period_status']
        self.assertEqual(period['status'], 'fail')
        self.assertEqual(period['missing_contributions'], 1)
        fields = period['issues'][0]['differences'][0]['fields']
        self.assertEqual(fields['failed_minute_count'], {'expected': 2, 'actual': 1})
        self.assertEqual(fields['alert_level'], {'expected': 'crit', 'actual': 'warn'})
        self.assertEqual(fields['avg_response_time'], {'expected': 40, 'actual': 25})

    def test_user_conditions_reuse_the_same_minutes(self):
        latency = {'metric': 'p99_response_time', 'op': '<=', 'value': 40}
        errors = self.plan['alert']['condition']
        cases = [
            ({'metric': 'p99_response_time', 'op': '<=', 'value': 100}, [(1, 'warn'), (0, 'ok')]),
            ({'metric': 'request_count', 'op': '>=', 'value': 2}, [(0, 'ok'), (1, 'warn')]),
            ({'metric': 'status_counts.503', 'op': '==', 'value': 0}, [(3, 'crit'), (0, 'ok')]),
            ({'metric': 'avg_response_time', 'op': '<', 'value': 30}, [(2, 'crit'), (1, 'warn')]),
            ({'metric': 'response_time_sum', 'op': '>', 'value': 40}, [(1, 'warn'), (0, 'ok')]),
            ({'metric': 'status_counts.200', 'op': '!=', 'value': 0}, [(2, 'crit'), (1, 'warn')]),
            # Two failed clauses for the same minute still count as one failed minute.
            ({'all': [latency, errors]}, [(2, 'crit'), (1, 'warn')]),
            ({'any': [latency, errors]}, [(1, 'warn'), (0, 'ok')]),
            ({'all': [{'any': [latency, errors]}, {'metric': 'request_count', 'op': '>', 'value': 1}]},
             [(1, 'warn'), (1, 'warn')]),
        ]
        for condition, expected_levels in cases:
            with self.subTest(condition=condition):
                plan = dict(self.plan, alert=dict(self.plan['alert'], condition=condition))
                expected = oracle(plan)
                self.assertEqual(expected['minute_stats'], self.expected['minute_stats'])
                measured = [row for row in expected['period_status'] if row['window_start'] < self.horizon]
                self.assertEqual([(row['failed_minute_count'], row['alert_level']) for row in measured], expected_levels)
                report = validate(expected, self.minutes, self.periods, horizon=self.horizon, complete=True, guarantee='e1')
                self.assertEqual(report['levels']['minute_stats']['status'], 'pass')
                self.assertEqual(report['levels']['period_status']['status'], 'fail')

    def test_inclusive_thresholds_and_crit_precedence(self):
        # Two minutes fail the condition in period 0, zero minutes in period 1.
        for m, n, levels in [(3, 4, ['ok', 'ok']), (2, 3, ['warn', 'ok']), (1, 2, ['crit', 'ok']),
                             (2, 2, ['crit', 'ok']), (0, 1, ['crit', 'warn'])]:
            with self.subTest(m=m, n=n):
                plan = dict(self.plan, alert=dict(self.plan['alert'], m=m, n=n))
                expected = oracle(plan)
                self.assertEqual(expected['minute_stats'], self.expected['minute_stats'])
                measured = [row for row in expected['period_status'] if row['window_start'] < self.horizon]
                self.assertEqual([row['failed_minute_count'] for row in measured], [2, 0])
                self.assertEqual([row['alert_level'] for row in measured], levels)

    def test_checker_catches_wrong_count_even_for_correct_level(self):
        self.periods[0]['failed_minute_count'] = 3  # Still crit at n=2.
        self.periods[1]['alert_level'] = 'warn'
        periods = self.check()['levels']['period_status']
        self.assertEqual(periods['status'], 'fail')
        first, second = [issue['differences'][0]['fields'] for issue in periods['issues']]
        self.assertEqual(first, {'failed_minute_count': {'expected': 2, 'actual': 3}})
        self.assertEqual(second, {'alert_level': {'expected': 'ok', 'actual': 'warn'}})

    def test_compensating_loss_and_repeat_inside_each_level(self):
        self.minutes[0]['request_ids'] = [2, 2]
        self.periods[0]['minute_windows'] = [0, 60_000, 60_000]
        for level in self.check(guarantee='a1')['levels'].values():
            self.assertEqual(level['status'], 'fail')
            self.assertEqual((level['missing_contributions'], level['extra_contributions']), (1, 1))

    def test_a1_only_permits_identical_correct_final_records(self):
        self.minutes.append(deepcopy(self.minutes[0]))
        self.periods.append(deepcopy(self.periods[0]))
        for level in self.check()['levels'].values():
            self.assertEqual(level['status'], 'fail')
        for level in self.check(guarantee='a1')['levels'].values():
            self.assertEqual(level['status'], 'pass')
            self.assertFalse(level['strict_output_match'])
            self.assertEqual(level['permitted_repeated_results'], 1)
        self.periods[-1]['alert_level'] = 'warn'
        self.assertEqual(self.check(guarantee='a1')['status'], 'fail')

    def test_wrong_fields_types_and_unexpected_windows(self):
        changes = {'status_counts': {'200': True, '503': 1}, 'response_time_sum': 39, 'avg_response_time': 19,
                   'p95_response_time': 29, 'p99_response_time': 31, 'request_ids': [True, 2]}
        self.minutes[0].update(changes)
        del self.periods[0]['alert_level']
        self.minutes.append(dict(self.minutes[1], window_start=120_000))
        self.periods.append(dict(self.periods[1], window_start='600000'))
        levels = self.check()['levels']
        issues = levels['minute_stats']['issues']
        self.assertEqual(set(issues[0]['differences'][0]['fields']), set(changes))
        self.assertIn('unexpected_result', issues[1]['errors'])
        self.assertEqual(levels['period_status']['status'], 'fail')
        self.assertTrue(any('invalid_window_start' in i['errors'] for i in levels['period_status']['issues']))

    def test_tail_windows_and_finalization(self):
        for topic, records in (('minute_stats', self.minutes), ('period_status', self.periods)):
            tail = next(row for row in self.expected[topic] if row['window_start'] == self.horizon)
            records.append(deepcopy(tail))
        for level in self.check()['levels'].values():
            self.assertEqual((level['status'], level['ignored_tail_results']), ('pass', 1))
        self.minutes[-1]['request_ids'].append(1)
        minute = self.check()['levels']['minute_stats']
        self.assertEqual((minute['status'], minute['extra_contributions']), ('fail', 1))
        self.periods[-1]['window_start'] += 600_000  # No planned tail in this period.
        self.assertEqual(self.check()['status'], 'fail')
        self.periods.clear()
        report = self.check(complete=False)
        self.assertEqual(report['status'], 'incomplete')
        periods = report['levels']['period_status']
        self.assertIsNone(periods['missing_contributions'])
        self.assertEqual(periods['issues'][0]['errors'], ['pending_result'])
        self.assertEqual(self.check()['levels']['period_status']['missing_contributions'], 4)

    def test_float_tolerance_is_only_for_comparison_with_the_reference(self):
        self.minutes[0]['avg_response_time'] += 1e-10
        self.assertEqual(self.check()['status'], 'pass')
        self.minutes.append(dict(self.minutes[0], avg_response_time=20))
        self.assertEqual(self.check(guarantee='a1')['status'], 'fail')
        self.minutes.pop()
        self.minutes[0]['avg_response_time'] = 20.01
        self.assertEqual(self.check()['status'], 'fail')

    def test_invalid_plans(self):
        for changes in ({'allowed_lateness_ms': 100}, {'evaluate_until_ms': 60_000}, {'period_ms': 10_000}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                oracle(dict(self.plan, **changes))
        for changes in ({'id': 1}, {'error_code': '500'}, {'response_time': -1},
                        {'timestamp': '1969-12-31T23:59:59.999'}, {'page': '/a'}):
            plan = deepcopy(self.plan)
            plan['actions'][0]['events'][1].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                oracle(plan)

    def test_invalid_or_missing_alert_is_rejected(self):
        base = self.plan['alert']
        for m, n in [(2, 1), (-1, 2), (True, 2), (1, 2.5)]:
            with self.subTest(m=m, n=n), self.assertRaises(ValueError):
                oracle(dict(self.plan, alert=dict(base, m=m, n=n)))
        for condition in (None, {}, {'all': []}, {'any': [{}]}, {'all': [], 'any': []},
                          dict(base['condition'], op='='), dict(base['condition'], metric='alert_level'),
                          dict(base['condition'], value=True), dict(base['condition'], value=float('inf'))):
            with self.subTest(condition=condition), self.assertRaises(ValueError):
                oracle(dict(self.plan, alert=dict(base, condition=condition)))
        plan = dict(self.plan)
        del plan['alert']
        with self.assertRaisesRegex(ValueError, 'alert.condition'):
            oracle(plan)
        with self.assertRaisesRegex(ValueError, 'alert.condition'):
            oracle(dict(plan, thresholds={'n': 1, 'm': 2}))

    def test_cli_checks_actual_input_and_requires_both_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan_path, report_path, observed = (root / name for name in ('plan.json', 'report.json', 'request.jsonl'))
            self.plan['actions'].append(dict(id='restart', type='fault', trigger={'type': 'test_start'},
                                             scenario='process_restart', target='taskmanager', duration_ms=1000))
            plan_path.write_text(json.dumps(self.plan))
            events = list(reversed(planned_events(self.plan)))
            observed.write_text(''.join(json.dumps(row) + '\n' for row in events))
            args = ['--plan', str(plan_path), '--report', str(report_path), '--observed-inputs', str(observed),
                    '--minute-stats', str(EXAMPLE / 'minute_stats.jsonl'), '--complete']
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(args), 1)
                self.assertEqual(read(report_path)['status'], 'invalid_input')
                args.extend(['--period-status', str(EXAMPLE / 'period_status.jsonl')])
                self.assertEqual(main(args), 0)
                self.assertEqual(read(report_path)['fault_execution'], 'not_checked')
                events[0] = events[1]
                observed.write_text(json.dumps(events))
                self.assertEqual(main(args), 1)
                self.assertEqual(read(report_path)['status'], 'invalid_input')
