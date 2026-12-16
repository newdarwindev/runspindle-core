import contextlib
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

from tools import check_authenticated_artifact_mutations as harness

SOURCE = "a" * 40


class AuthenticatedMutationShardsTest(unittest.TestCase):
    def recorded_shards(self) -> list[dict[str, Any]]:
        return [
            {
                "status": "passed",
                "source_sha": SOURCE,
                "evidence_class": "component_mutation",
                "clean_baseline": {
                    "status": "passed",
                    "required_named_tests": harness.baseline_cases(),
                },
                "features": harness.FEATURES,
                "qualification_target_unchanged": True,
                "shard": {"index": index, "count": harness.SHARD_COUNT},
                "mutations": [
                    harness.coverage_record(name, case)
                    for name, case, _ in harness.selected_mutations(index)
                ],
            }
            for index in range(1, harness.SHARD_COUNT + 1)
        ]

    def test_all_ten_mutations_have_one_shard(self) -> None:
        receipts = self.recorded_shards()
        self.assertEqual(
            [len(receipt["mutations"]) for receipt in receipts], [2, 2, 2, 2, 2]
        )
        self.assertEqual(
            [
                record["mutation"]
                for receipt in receipts
                for record in receipt["mutations"]
            ],
            [
                "premature-acceptance-commit",
                "untrusted-parser-diagnostic",
                "forged-validator",
                "forged-producer",
                "native-scope",
                "commit-authority",
                "byte-length",
                "retained-validation",
                "canonical-order",
                "retained-artifact-links",
            ],
        )
        self.assertEqual(
            harness.verify_shards(list(reversed(receipts)), SOURCE)[
                "authenticated_artifact_mutations"
            ],
            10,
        )
        self.assertEqual(len(harness.selected_mutations(None)), 10)

    def test_no_missing_duplicate_failed_or_stale_shard_can_pass(self) -> None:
        receipts = self.recorded_shards()
        bad_receipts = (
            receipts[:-1],
            receipts[:-1] + [receipts[0]],
            receipts[:-1] + [receipts[-1] | {"status": "cancelled"}],
            receipts[:-1] + [receipts[-1] | {"source_sha": "b" * 40}],
            receipts[:-1] + [receipts[-1] | {"mutations": []}],
            receipts[:-1] + [receipts[-1] | {"clean_baseline": {"status": "passed"}}],
        )
        for bad in bad_receipts:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                harness.verify_shards(bad, SOURCE)

    def test_shard_reuses_one_private_source_tree_and_cleans_only_baseline(
        self,
    ) -> None:
        calls: list[tuple[Path, str | None, bool]] = []

        def run_case(
            source: Path,
            _target: object,
            _builder: object,
            case: str | None,
            *,
            clean: bool = False,
        ) -> subprocess.CompletedProcess[str]:
            calls.append((source, case, clean))
            if case is None:
                all_pass = "\n".join(
                    f"test {name} ... ok" for name in harness.baseline_cases()
                )
                return subprocess.CompletedProcess([], 0, all_pass, "")
            return subprocess.CompletedProcess(
                [],
                101,
                f"test {case} ... FAILED",
                "error: test failed, to rerun pass `--test authenticated_artifacts`",
            )

        with (
            patch.object(harness, "checkout_sha", return_value=SOURCE),
            patch.object(harness, "select", return_value=(None, {})),
            patch.object(
                harness,
                "isolated_target",
                return_value=contextlib.nullcontext(harness.ROOT),
            ),
            patch.object(harness, "run_case", side_effect=run_case),
        ):
            receipt = harness.run_mutations(1)
        self.assertIsNone(calls[0][1])
        self.assertEqual(
            [case for _, case, _ in calls[1:]],
            [case for _, case, _ in harness.selected_mutations(1)],
        )
        self.assertTrue(all(source == calls[0][0] for source, _, _ in calls))
        self.assertEqual([clean for _, _, clean in calls], [True, False, False])
        self.assertEqual(receipt, self.recorded_shards()[0])

    def test_mutant_source_writes_advance_cargo_freshness(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "authenticated_artifacts.rs"
            harness.write_source(source, "baseline")
            baseline_mtime = source.stat().st_mtime_ns

            harness.write_source(source, "mutant")

            self.assertGreater(source.stat().st_mtime_ns, baseline_mtime)
            self.assertEqual(source.read_text(), "mutant")

    def test_mutant_case_runs_cargo_test_without_cleaning_the_shared_target(
        self,
    ) -> None:
        expected = subprocess.CompletedProcess([], 0, "ok", "")
        with patch.object(harness, "container_run", return_value=expected) as run:
            result = harness.run_case(Path("/source"), Path("/target"), {}, "case")

        self.assertIs(result, expected)
        self.assertEqual(run.call_count, 1)
        command = run.call_args.args[3]
        self.assertEqual(command[:2], ["cargo", "test"])
        self.assertIn("case", command)
        self.assertEqual(run.call_args.args[4], harness.MUTANT_TIMEOUT_SECONDS)

    def test_baseline_cleans_target_before_running_cargo_test(self) -> None:
        expected = subprocess.CompletedProcess([], 0, "ok", "")
        with patch.object(harness, "container_run", return_value=expected) as run:
            result = harness.run_case(
                Path("/source"), Path("/target"), {}, None, clean=True
            )

        self.assertIs(result, expected)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args_list[0].args[3][1], "clean")
        self.assertEqual(run.call_args_list[1].args[3][:2], ["cargo", "test"])
        self.assertEqual(
            run.call_args_list[1].args[4], harness.BASELINE_TIMEOUT_SECONDS
        )


if __name__ == "__main__":
    unittest.main()
