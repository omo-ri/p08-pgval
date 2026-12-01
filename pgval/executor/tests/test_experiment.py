import json
from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from pgval.executor.metrics import bins, confirmed_recovery
from pgval.executor.audit import classify, classify_inputs, fault_evidence
from pgval.executor.stand import Flink, Stand
from pgval.generator.main import generate

try:
    from pgval.executor.experiment import Journal, actions, preflight
    from pgval.executor.kafka_io import Broker
except ModuleNotFoundError as error:
    if error.name != "confluent_kafka":
        raise
    Broker = None


class EvidenceTests(unittest.TestCase):
    def test_restart_requires_restored_checkpoint(self):
        action = {"id": "restart", "type": "fault", "scenario": "process_restart", "trigger": {"type": "test_start"},
                  "duration_ms": 1000}
        summary = {"jobs": [{"initial_attempt": {"attempt": 0}, "initial_checkpoint": 1}]}
        final = {"final_attempt": {"attempt": 1}, "restored_checkpoint": {"id": 2}, "completed_checkpoint": {"id": 3}}
        phases = [
            {"phase": "started"}, {"phase": "kill_requested", "started_at": "old", "container": "worker"},
            {"phase": "fault_applied", "monotonic_ns": 10, "exit_code": 137, "container": "worker"},
            {"phase": "fault_removed", "monotonic_ns": 1_000_000_010, "started_at": "new", "container": "worker"},
            {"phase": "completed"},
        ]
        journal = [{"action_id": "restart", **row} for row in phases]
        args = ({"actions": [action]}, {}, summary, {"jobs": [final]}, {}, journal, None)
        self.assertEqual(len(fault_evidence(*args)[0]), 1)
        del final["restored_checkpoint"]
        confirmed, errors = fault_evidence(*args)
        self.assertEqual(confirmed, [])
        self.assertIn("unverified process replacement", errors[0])

    def test_bad_output_with_verified_input_is_an_application_error(self):
        expect = [{"id": 1}, {"id": 2}]
        input_check = classify_inputs(expect, list(reversed(expect)))
        self.assertEqual(classify(input_check["status"], [], ["missing clickIds"], "invalid_input"), "incorrect_output")
        input_check = classify_inputs(expect, [expect[0], expect[0]])
        self.assertEqual(input_check["missing"], 1)
        self.assertEqual(classify(input_check["status"], [], [], "invalid_input"), "invalid_input")

    def test_checkpoint_boundary_includes_preexisting_inflight_checkpoint(self):
        flink = Flink("http://unused", "window", 1)
        flink.watermark = lambda threshold: {"required": threshold}
        flink.attempt = Mock(return_value={"attempt": 0, "status": "RUNNING"})
        flink.checkpoints = Mock(side_effect=[
            {"history": [{"id": 13}, {"id": 12}]},
            {"latest": {"completed": {"id": 13, "status": "COMPLETED"}}},
            {"latest": {"completed": {"id": 14, "status": "COMPLETED"}}},
        ])
        proof = flink.finalization(59999)
        self.assertEqual(proof["completed_checkpoint"]["id"], 14)

    def test_checkpoint_from_a_different_attempt_does_not_close_the_window(self):
        flink = Flink("http://unused", "window", 1)
        flink.attempt = Mock(side_effect=[{"attempt": 0, "status": "RUNNING"}, {"attempt": 1, "status": "RUNNING"}])
        flink.watermark = Mock(return_value={"required": 59999})
        flink.checkpoints = Mock(side_effect=[
            {"history": [{"id": 13}]},
            {"latest": {"completed": {"id": 14, "status": "COMPLETED"}}},
        ])
        with self.assertRaisesRegex(RuntimeError, "changed during finalization"):
            flink.finalization(59999)

    def test_unconfirmed_kill_is_not_a_fault(self):
        stand = Stand.__new__(Stand)
        stand.project = "fixture"
        stand.compose = Mock(return_value="local-container")
        stand.state = Mock(side_effect=[{"Running": True, "StartedAt": "old"},
                                       {"Running": False, "ExitCode": 1}])
        log, release = Mock(), Mock()
        with self.assertRaisesRegex(RuntimeError, "Unconfirmed SIGKILL"):
            stand.restart("taskmanager", 1, log, release)
        self.assertEqual([call.args[0] for call in log.call_args_list], ["kill_requested"])
        release.assert_not_called()

    def test_recovery_requires_three_full_bins_and_active_input(self):
        seconds = [2, 5, 12, 14, 16, 23, 24, 26, 32, 34, 36]
        points = bins([s * 10**9 for s in seconds], 0, 39 * 10**9, 10)
        self.assertEqual([p["unique_requests"] for p in points], [2, 3, 3])
        self.assertIsNone(confirmed_recovery(points, 0.3))
        points.append({"events_per_second": 0.3, "end_s": 40})
        self.assertEqual(confirmed_recovery(points, 0.3), 40)


@unittest.skipIf(Broker is None, "Install the executor Kafka client to run Kafka-specific tests")
class RunnerTests(unittest.TestCase):
    def test_two_level_fixture_has_no_output_spec_and_allows_sparse_tail(self):
        root = Path(__file__).resolve().parents[2]
        plan = json.loads((root / "validator/examples/two-level/plan.json").read_text())
        profile = json.loads((root / "app/http-profile.json").read_text())
        del plan["input"]["key_field"]
        for request in plan["actions"][-1]["events"]:
            shifted = datetime.fromisoformat(request["timestamp"]) + timedelta(minutes=1)
            request["timestamp"] = shifted.isoformat(timespec="milliseconds")
        self.assertEqual(preflight(plan, profile), [])
        plan["input"]["key_field"] = "page"
        with self.assertRaisesRegex(ValueError, "must name an event field"):
            preflight(plan, profile)
        del plan["input"]["key_field"]
        plan["actions"][-1]["events"].pop()
        with self.assertRaisesRegex(ValueError, "two distinct tail minutes"):
            preflight(plan, profile)

    def test_unknown_fault_rejected_before_publication(self):
        fault = dict(id="fault", type="fault", trigger={"type": "test_start"}, scenario="unknown",
                     target="taskmanager", duration_ms=1)
        plan, _ = generate(faults=[fault])
        profile = json.loads((Path(__file__).resolve().parents[1] / "sst.json").read_text())
        with self.assertRaisesRegex(ValueError, "Unknown fault"):
            preflight(plan, profile)

    def test_stage_timeout_never_calls_restart(self):
        fault = dict(id="fault", type="fault", trigger={"type":"signal","name":"before_minute_emit","timeout_ms":10},
                     scenario="process_restart", target="taskmanager", duration_ms=1, parameters={"window_start": 0})
        plan, _ = generate(faults=[fault])
        with tempfile.TemporaryDirectory() as directory:
            stand, broker = Mock(), Mock()
            stand.out = Path(directory)
            log = Journal(stand.out / "journal.jsonl")
            try:
                with self.assertRaises(TimeoutError):
                    actions(plan, stand, broker, log)
            finally:
                log.file.close()
            stand.restart.assert_not_called()

    def test_consumer_eof_and_stable_offset_both_required(self):
        broker = Broker.__new__(Broker)
        broker.failure = None
        broker.eof = {"click": 4}
        broker.offsets = Mock(side_effect=[{"click": 6}, {"click": 4}, {"click": 6}, {"click": 6},
                                          {"click": 6}, {"click": 6}])
        def probes(description, probe, timeout):
            self.assertIsNone(probe())
            self.assertIsNone(probe())
            broker.eof["click"] = 6
            return probe()
        with patch("pgval.executor.kafka_io.wait_for", probes):
            self.assertEqual(broker.drained(1)["consumer_eof"], {"click": 6})
