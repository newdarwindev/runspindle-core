import contextlib
import io
import os
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from tools import hygiene, run_prepared_rust


class PreparedRustDiagnosticsTests(unittest.TestCase):
    def run_case(
        self, outcomes: list[object], *, selection_fails: bool = False
    ) -> tuple[int, str, str, list[float]]:
        out, err = io.StringIO(), io.StringIO()
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory}),
            patch("tools.run_prepared_rust.select") as select,
            patch("tools.prepared_builder.subprocess.run", side_effect=outcomes) as run,
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            select.return_value = ("linux/x86_64", {"builder_image_id": "pinned-test"})
            if selection_fails:
                select.side_effect = RuntimeError("private input path")
            code = run_prepared_rust.main(["test"])
        return (
            code,
            out.getvalue(),
            err.getvalue(),
            [call.kwargs["timeout"] for call in run.call_args_list],
        )

    def test_runtime_timeout_and_unchanged_owned_cleanup(self) -> None:
        timeout = subprocess.TimeoutExpired(
            ["private command"], 540, output="private child output"
        )
        removed = subprocess.CompletedProcess([], 0, "")
        code, out, err, deadlines = self.run_case([timeout, removed, removed])
        self.assertEqual((code, out, deadlines), (1, "", [540, 15, 15]))
        self.assertNotIn("private", err)
        self.assertEqual(hygiene.reported_failure(err)["stage"], "builder_runtime")
        self.assertEqual(hygiene.reported_failure(err)["code"], "timeout")

    def test_cleanup_failure_supersedes_runtime_timeout_once(self) -> None:
        timeout = subprocess.TimeoutExpired(["private command"], 540)
        removed = subprocess.CompletedProcess([], 0, "")
        remains = subprocess.CompletedProcess([], 0, "private container name")
        code, out, err, deadlines = self.run_case([timeout, removed, remains])
        self.assertEqual((code, out, deadlines), (1, "", [540, 15, 15]))
        self.assertNotIn("private", err)
        self.assertEqual(hygiene.reported_failure(err)["stage"], "builder_cleanup")
        self.assertEqual(hygiene.reported_failure(err)["code"], "failed")
        self.assertEqual(err.count("verification_diagnostic"), 1)

    def test_cleanup_timeout_covers_its_own_boundary(self) -> None:
        passed = subprocess.CompletedProcess([], 0, "")
        timeout = subprocess.TimeoutExpired(["private command"], 15)
        code, out, err, deadlines = self.run_case([passed, timeout])
        self.assertEqual((code, out, deadlines), (1, "", [540, 15]))
        self.assertNotIn("private", err)
        self.assertEqual(hygiene.reported_failure(err)["stage"], "builder_cleanup")
        self.assertEqual(hygiene.reported_failure(err)["code"], "timeout")

    def test_selection_failure_does_not_start_builder_or_print_exception(self) -> None:
        code, out, err, deadlines = self.run_case([], selection_fails=True)
        self.assertEqual((code, out, deadlines), (1, "", []))
        self.assertNotIn("private", err)
        self.assertEqual(hygiene.reported_failure(err)["stage"], "builder_selection")
        self.assertEqual(hygiene.reported_failure(err)["code"], "unavailable")

    def test_exit_status_and_existing_output_classification_preserved(self) -> None:
        removed = subprocess.CompletedProcess([], 0, "")
        for status, expected in (
            (0, None),
            (101, "builder_runtime"),
        ):
            with self.subTest(status=status):
                result = subprocess.CompletedProcess([], status, "synthetic output")
                code, out, err, deadlines = self.run_case([result, removed, removed])
                self.assertEqual(
                    (code, out, deadlines), (status, "synthetic output", [540, 15, 15])
                )
                if expected is None:
                    self.assertEqual(err, "")
                else:
                    self.assertEqual(hygiene.reported_failure(err)["stage"], expected)
                    self.assertEqual(hygiene.reported_failure(err)["code"], "nonzero")
        failure = subprocess.CompletedProcess(
            [], 101, "error: could not compile fixture"
        )
        code, out, err, _ = self.run_case([failure, removed, removed])
        self.assertEqual((code, err), (101, ""))
        self.assertEqual(hygiene.reported_failure(out)["category"], "compiler_failure")

    def test_outer_hygiene_timeout_remains_independent(self) -> None:
        summary = hygiene.failure_summary(
            {"checks": [{"id": "rust-test", "status": "failed", "reason": "timeout"}]}
        )
        self.assertEqual(
            summary,
            [
                "hygiene failure: check=rust-test reason=timeout reported=unclassified (unverified)"
            ],
        )
