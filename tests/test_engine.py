import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from workflow_recovery.engine import (WorkflowError, parse_workflow, events, run,
                                      load_json, checkpoint_data, validate_checkpoint)


def workflow(*tasks):
    return parse_workflow({"version": 1, "tasks": list(tasks)})


class EngineTests(unittest.TestCase):
    def test_topological_order_with_stable_tiebreak(self):
        w = workflow({"id": "c", "depends_on": ["a", "b"]}, {"id": "b"}, {"id": "a"})
        self.assertEqual(w.order, ("a", "b", "c"))

    def test_lexical_ready_not_input_order(self):
        w = workflow({"id": "z"}, {"id": "a", "depends_on": ["b"]}, {"id": "b"})
        self.assertEqual(w.order, ("b", "a", "z"))

    def test_unknown_dependency(self):
        with self.assertRaisesRegex(WorkflowError, "unknown dependency"):
            workflow({"id": "a", "depends_on": ["b"]})

    def test_cycle(self):
        with self.assertRaisesRegex(WorkflowError, "cycle"):
            workflow({"id": "a", "depends_on": ["b"]}, {"id": "b", "depends_on": ["a"]})

    def test_self_dependency(self):
        with self.assertRaises(WorkflowError):
            workflow({"id": "a", "depends_on": ["a"]})

    def test_duplicate_task(self):
        with self.assertRaises(WorkflowError):
            workflow({"id": "a"}, {"id": "a"})

    def test_duplicate_dependency(self):
        with self.assertRaises(WorkflowError):
            workflow({"id": "a"}, {"id": "b", "depends_on": ["a", "a"]})

    def test_bad_retries(self):
        for value in (True, -1, 0, 21, 1.0, "3"):
            with self.subTest(value=value), self.assertRaises(WorkflowError):
                workflow({"id": "a", "max_attempts": value})

    def test_unknown_field(self):
        with self.assertRaisesRegex(WorkflowError, "unrecognized"):
            workflow({"id": "a", "command": "not allowed"})

    def test_retry_then_success(self):
        w = workflow({"id": "a", "max_attempts": 3, "fail_until": 2}, {"id": "b", "depends_on": ["a"]})
        report = run(w)
        self.assertEqual([e["status"] for e in report["events"]],
                         ["retry", "retry", "succeeded", "succeeded"])
        self.assertEqual(report["summary"]["succeeded"], 2)

    def test_failure_blocks_descendants_but_not_independent(self):
        w = workflow({"id": "a", "fail_until": 1}, {"id": "b", "depends_on": ["a"]},
                     {"id": "c", "depends_on": ["b"]}, {"id": "d"})
        report = run(w)
        self.assertEqual(report["states"], {"a": "failed", "b": "blocked", "c": "blocked", "d": "succeeded"})
        self.assertEqual(report["events"][2]["blocked_by"], ["b"])

    def test_exact_limit_does_not_interrupt_complete_run(self):
        report = run(workflow({"id": "a"}), max_events=1)
        self.assertFalse(report["interrupted"])

    def test_resume_matches_full_run(self):
        w = workflow({"id": "a", "max_attempts": 3, "fail_until": 2}, {"id": "b", "depends_on": ["a"]})
        with tempfile.TemporaryDirectory() as temp:
            cp = Path(temp) / "checkpoint.json"
            first = run(w, cp, max_events=1)
            self.assertTrue(first["interrupted"])
            self.assertEqual(first["states"]["a"], "retry")
            second = run(w, cp, resume=True)
            self.assertFalse(second["interrupted"])
            self.assertEqual(second["previous_events"], 1)
            self.assertEqual(second["events"], run(w)["events"])
            self.assertEqual(run(w, cp, resume=True)["new_events"], 0)

    def test_zero_event_checkpoint(self):
        w = workflow({"id": "a"})
        with tempfile.TemporaryDirectory() as temp:
            cp = Path(temp) / "cp.json"
            report = run(w, cp, max_events=0)
            self.assertTrue(report["interrupted"])
            self.assertEqual(load_json(cp)["events"], [])
            self.assertEqual(run(w, cp, resume=True)["summary"]["succeeded"], 1)

    def test_checkpoint_rejects_changed_workflow(self):
        w = workflow({"id": "a"})
        with self.assertRaisesRegex(WorkflowError, "fingerprint"):
            validate_checkpoint(workflow({"id": "b"}), checkpoint_data(w, []))

    def test_checkpoint_rejects_corrupt_event(self):
        w = workflow({"id": "a"})
        history = list(events(w))
        history[0]["attempt"] = True
        with self.assertRaisesRegex(WorkflowError, "valid event prefix"):
            validate_checkpoint(w, checkpoint_data(w, history))

    def test_canonical_workflow_hash(self):
        a = workflow({"id": "b", "depends_on": ["c", "a"]}, {"id": "a"}, {"id": "c"})
        b = workflow({"id": "a"}, {"id": "b", "depends_on": ["a", "c"], "max_attempts": 1},
                     {"id": "c", "depends_on": [], "fail_until": 0})
        self.assertEqual(a.fingerprint, b.fingerprint)

    def test_existing_checkpoint_rejected_without_resume(self):
        w = workflow({"id": "a"})
        with tempfile.TemporaryDirectory() as temp:
            cp = Path(temp) / "cp.json"
            cp.write_text("precious")
            with self.assertRaisesRegex(WorkflowError, "already exists"):
                run(w, cp)
            self.assertEqual(cp.read_text(), "precious")

    def test_duplicate_json_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp) / "input.json"
            p.write_text('{"version":1,"version":2}')
            with self.assertRaisesRegex(WorkflowError, "duplicate JSON"):
                load_json(p)

    def test_invalid_constant_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp) / "input.json"
            p.write_text('{"x":NaN}')
            with self.assertRaisesRegex(WorkflowError, "invalid JSON constant"):
                load_json(p)


class CliTests(unittest.TestCase):
    def invoke(self, *args):
        return subprocess.run([sys.executable, "-m", "workflow_recovery", *args],
                              capture_output=True, text=True, check=False)

    def test_success_and_failure_exit_codes(self):
        result = self.invoke("examples/retry-recovery.json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["summary"]["succeeded"], 5)
        result = self.invoke("examples/permanent-failure.json")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)["summary"]["blocked"], 2)

    def test_checkpoint_resume_cli(self):
        with tempfile.TemporaryDirectory() as temp:
            cp = str(Path(temp) / "cp.json")
            first = self.invoke("examples/retry-recovery.json", "--checkpoint", cp, "--max-events", "4")
            self.assertEqual(first.returncode, 3, first.stderr)
            second = self.invoke("examples/retry-recovery.json", "--checkpoint", cp, "--resume")
            self.assertEqual(second.returncode, 0, second.stderr)
            self.assertEqual(json.loads(second.stdout)["previous_events"], 4)

    def test_workflow_path_protected(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "workflow.json"
            path.write_text('{"version":1,"tasks":[{"id":"a"}]}')
            result = self.invoke(str(path), "--checkpoint", str(path))
            self.assertEqual(result.returncode, 2)
            self.assertIn("must not overwrite", result.stderr)
            self.assertEqual(json.loads(path.read_text())["version"], 1)


if __name__ == "__main__":
    unittest.main()
