import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from pgval.experiments import kt2_series


class SeriesResumeTests(unittest.TestCase):
    def test_trial_rejected_after_stand_change_cannot_be_reused(self):
        def completed(command, **kwargs):
            destination = Path(command[command.index("--out") + 1])
            destination.mkdir()
            plan = Path(command[command.index("--plan") + 1])
            digest = hashlib.sha256(plan.read_bytes()).hexdigest()
            kt2_series.write(destination / "summary.json", {
                "execution": "completed", "validation": {"status": "pass"}, "plan_sha256": digest,
            })

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            with (patch.object(kt2_series, "stand_hashes", side_effect=[{"jar": "old"}, {"jar": "old"}, {"jar": "new"}]),
                  patch.object(kt2_series.subprocess, "run", side_effect=completed)):
                with self.assertRaisesRegex(RuntimeError, "changed during"):
                    kt2_series.suite(path, [11])
            rejected = json.loads((path / "series.json").read_bytes())["runs"][0]
            self.assertNotIn("status", rejected)
            with (patch.object(kt2_series, "stand_hashes", return_value={"jar": "old"}),
                  patch.object(kt2_series, "inspect", return_value={"status": "pass"}),
                  patch.object(kt2_series.subprocess, "run", side_effect=completed) as execute):
                kt2_series.suite(path, [11])
            accepted = json.loads((path / "series.json").read_bytes())["runs"][0]
            self.assertEqual(accepted["folder"], rejected["folder"] + "-attempt2")
            self.assertEqual(execute.call_count, 4)
