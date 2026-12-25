"""Exercise the mutation_4 checker with synthetic, independently captured streams."""

import contextlib
import io
import json
import runpy
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "tools/check_outbox_mutations.py"
STORE_CASE = "missing_whole_store_rejects_old_request_without_reserving_or_resending"
WAL_CASE = "refused_wal_write_preserves_reservation_and_delivery_across_reopen"


class OutboxMutationCheckerTests(unittest.TestCase):
    def run_checker(self, failure: str = "") -> str:
        output = io.StringIO()
        cues = {
            STORE_CASE: "rebuilt store recorded outbox for the old request",
            WAL_CASE: "a refused WAL commit must not report successful delivery",
        }

        def cargo(
            command: list[str], **options: object
        ) -> subprocess.CompletedProcess[str]:
            if command[command.index("cargo") + 1] == "clean":
                return subprocess.CompletedProcess(command, 0, "", "")
            self.assertEqual(command[-2:], ["--", "--exact"])
            self.assertEqual(options["stdout"], subprocess.PIPE)
            self.assertEqual(options["stderr"], subprocess.PIPE)
            case = command[-3]
            self.assertIn(f"fn {case}()", (ROOT / "tests/outbox.rs").read_text())
            out = f"test {case} ... FAILED\n"
            err = "Compiling synthetic crate\n"
            if failure == "stderr_only":
                return subprocess.CompletedProcess(command, 101, "", out + cues[case])
            if failure == "compile":
                err += "error: could not compile synthetic crate\n"
            out += cues.get(case, "")
            return subprocess.CompletedProcess(command, 101, out, err)

        with (
            patch.object(sys, "path", sys.path.copy()),
            patch(
                "tools.prepared_builder.select",
                return_value=("linux/x86_64", {"builder_image_id": "fixture"}),
            ),
            patch(
                "tools.mutation_target.isolated_target",
                return_value=contextlib.nullcontext(Path("synthetic-target")),
            ),
            patch("subprocess.run", side_effect=cargo),
            contextlib.redirect_stdout(output),
        ):
            runpy.run_path(str(CHECKER))
        return output.getvalue()

    def test_all_eight_cases_use_separate_streams(self) -> None:
        report = json.loads(self.run_checker())
        self.assertEqual(report["status"], "passed")
        cases = {row["test"] for row in report["mutations"]}
        self.assertEqual(len(cases), 8)
        self.assertTrue({STORE_CASE, WAL_CASE} <= cases)

    def test_stderr_cannot_supply_a_verdict_or_hide_a_compile_error(self) -> None:
        for failure in ("stderr_only", "compile"):
            with self.subTest(failure=failure):
                with self.assertRaisesRegex(
                    AssertionError, "reserve-after-whole-store-loss"
                ):
                    self.run_checker(failure)
