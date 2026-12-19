import subprocess
import unittest

from tools.outbox_mutation_verdict import detected


class OutboxMutationVerdictTest(unittest.TestCase):
    def test_stderr_noise_does_not_hide_stdout_failure(self) -> None:
        result = subprocess.CompletedProcess(
            [], 101, "test check ... FAILED\n", "Compiling crate\n"
        )
        self.assertTrue(detected("ordinary", "check", result))

    def test_stderr_cannot_forge_behavioral_fail(self) -> None:
        result = subprocess.CompletedProcess([], 101, "", "test check ... FAILED\n")
        self.assertFalse(detected("ordinary", "check", result))

    def test_compile_failure_vetoes_on_both_streams(self) -> None:
        for out, err in [
            ("test check ... FAILED\ncould not compile", ""),
            ("test check ... FAILED", "could not compile"),
        ]:
            result = subprocess.CompletedProcess([], 101, out, err)
            self.assertFalse(detected("ordinary", "check", result))

    def test_success_and_signal_do_not_qualify(self) -> None:
        for code in (0, -9):
            result = subprocess.CompletedProcess([], code, "test check ... FAILED", "")
            self.assertFalse(detected("ordinary", "check", result))

    def test_first_two_keep_exact_expected_outcome(self) -> None:
        for name, cue in (
            (
                "reserve-after-whole-store-loss",
                "rebuilt store recorded outbox for the old request",
            ),
            (
                "claim-delivery-after-failed-settlement-commit",
                "a refused WAL commit must not report successful delivery",
            ),
        ):
            failed = "test check ... FAILED\n"
            forged = subprocess.CompletedProcess([], 101, failed, cue)
            observed = subprocess.CompletedProcess([], 101, failed + cue, "")
            self.assertFalse(detected(name, "check", forged))
            self.assertTrue(detected(name, "check", observed))
