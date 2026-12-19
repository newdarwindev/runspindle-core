"""Synthetic observation cases; no Actions, VM, or admission operations."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

from tools import core_aggregate_dependencies as observer

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 18, 18, 30, tzinfo=UTC)
HEAD = "a" * 40


def fixture() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "observed_at": "2026-12-18T18:30:00Z",
        "repository": observer.REPOSITORY,
        "workflow_id": observer.WORKFLOW_ID,
        "workflow_path": observer.WORKFLOW_PATH,
        "run_id": 101,
        "run_attempt": 1,
        "head_sha": HEAD,
        "head_ref": f"ci/strix-pr-100-{HEAD}",
        "subject": {"kind": "pr", "number": 100, "current_head_sha": HEAD},
        "aggregate_job_id": 212,
        "jobs": [
            {
                "id": 200 + i,
                "name": name,
                "run_id": 101,
                "run_attempt": 1,
                "head_sha": HEAD,
                "status": "queued" if name == observer.AGGREGATE else "completed",
                "conclusion": None if name == observer.AGGREGATE else "success",
            }
            for i, name in enumerate((*observer.NEEDS, observer.AGGREGATE))
        ],
    }


def job(snapshot: dict[str, Any], name: str) -> dict[str, Any]:
    value: dict[str, Any] = next(
        row for row in snapshot["jobs"] if row["name"] == "validation / " + name
    )
    return value


def shown(row: dict[str, Any]) -> dict[str, object]:
    return {key: row[key] for key in ("id", "name", "status", "conclusion")}


class CoreAggregateDependenciesTests(unittest.TestCase):
    def test_fixture_failed_and_canceled_mutations_are_blocked(self) -> None:
        row = fixture()
        job(row, "mutation_3")["conclusion"] = "failure"
        job(row, "mutation_1")["conclusion"] = "cancelled"
        original = copy.deepcopy(row)
        result = self.classify(row)
        self.assertEqual(result["disposition"], "blocked")
        self.assertFalse(result["dependency_ready"])
        self.assertEqual(
            result["failed_prerequisites"],
            [shown(job(row, "mutation_1")), shown(job(row, "mutation_3"))],
        )
        self.assertEqual(
            result["raw_github_aggregate"], shown(job(row, "strix-linux-x64"))
        )
        self.assertEqual(row, original)

    def test_fixture_canceled_quality_is_blocked(self) -> None:
        row = fixture()
        job(row, "quality")["conclusion"] = "cancelled"
        result = self.classify(row)
        self.assertEqual(result["disposition"], "blocked")
        self.assertEqual(result["failed_prerequisites"], [shown(job(row, "quality"))])

    def test_viable_current_aggregate_is_ready_only_for_dependency_checks(self) -> None:
        row = fixture()
        result = self.classify(row)
        self.assertEqual(result["disposition"], "dependency_ready")
        self.assertTrue(result["report_only"])
        self.assertTrue(result["dependency_ready"])
        self.assertNotIn("admitted", result)
        self.assertNotIn("runnable", result)

    def test_still_running_and_transitive_shard_failure(self) -> None:
        row = fixture()
        pending = job(row, "auth_2")
        pending.update(status="in_progress", conclusion=None)
        result = self.classify(row)
        self.assertEqual(result["disposition"], "waiting")
        self.assertEqual(result["pending_prerequisites"], [shown(pending)])
        pending.update(status="completed", conclusion="failure")
        result = self.classify(row)
        self.assertEqual(result["disposition"], "blocked")
        self.assertEqual(result["failed_prerequisites"], [shown(pending)])

    def test_fresh_changed_head_obsoletes_but_never_relabels_raw_queue(self) -> None:
        row = fixture()
        row["subject"]["current_head_sha"] = "b" * 40
        result = self.classify(row)
        self.assertEqual(result["disposition"], "obsolete")
        self.assertFalse(result["dependency_ready"])
        self.assertEqual(
            result["raw_github_aggregate"], shown(job(row, "strix-linux-x64"))
        )

    def test_stale_future_and_missing_prerequisites_cannot_be_ready(self) -> None:
        row = fixture()
        for when in (NOW + timedelta(seconds=121), NOW - timedelta(seconds=1)):
            with self.subTest(when=when):
                result = self.classify(row, now=when)
                self.assertEqual(result["reason"], "observation_not_fresh")
                self.assertEqual(result["disposition"], "unknown")
                self.assertFalse(result["dependency_ready"])
                self.assertEqual(
                    result["raw_github_aggregate"], shown(job(row, "strix-linux-x64"))
                )
        row["jobs"].remove(job(row, "auth_3"))
        self.assertEqual(self.classify(row)["reason"], "missing_prerequisite")

    def test_wrong_attempt_run_or_head_never_counts_success(self) -> None:
        for field, value in (
            ("run_attempt", 2),
            ("run_id", 102),
            ("head_sha", "b" * 40),
        ):
            with self.subTest(field=field):
                row = fixture()
                job(row, "quality")[field] = value
                result = self.classify(row)
                self.assertEqual(result["reason"], "mixed_job_identity")
                self.assertFalse(result["dependency_ready"])

    def test_wrong_route_subject_and_aggregate_are_unknown(self) -> None:
        for field, value, reason in (
            ("workflow_id", 99, "unmatched_workflow"),
            ("workflow_path", "not_the_required_check", "unmatched_workflow"),
            ("repository", "different/core", "unmatched_workflow"),
            ("head_ref", f"ci/strix-pr-101-{HEAD}", "mismatched_subject"),
            ("aggregate_job_id", 991, "missing_or_mismatched_aggregate"),
        ):
            with self.subTest(field=field):
                row = fixture()
                row[field] = value
                result = self.classify(row)
                self.assertEqual(result["disposition"], "unknown")
                self.assertEqual(result["reason"], reason)
        row = fixture()
        row["subject"]["number"] = True
        self.assertEqual(self.classify(row)["reason"], "invalid_observation")

    def test_duplicate_and_conflicting_terminal_job_metadata_are_unknown(self) -> None:
        row = fixture()
        row["jobs"][-2] = copy.deepcopy(job(row, "quality"))
        result = self.classify(row)
        self.assertEqual(result["reason"], "invalid_job_inventory")
        row = fixture()
        job(row, "quality").update(status="queued")
        self.assertEqual(self.classify(row)["reason"], "invalid_job_inventory")

    def test_source_not_locally_verifiable_or_not_reviewed_is_unknown(self) -> None:
        for reason in (
            "exact_source_unavailable",
            "unreviewed_workflow",
            "unreviewed_partition_manifest",
        ):
            with (
                self.subTest(reason=reason),
                patch.object(
                    observer,
                    "read_source",
                    side_effect=observer.ObservationError(reason),
                ),
            ):
                result = observer.reconcile(fixture(), ROOT, now=NOW)
                self.assertEqual(result["disposition"], "unknown")
                self.assertFalse(result["dependency_ready"])
                self.assertEqual(result["reason"], reason)

    def test_completed_aggregate_is_not_queued(self) -> None:
        row = fixture()
        job(row, "strix-linux-x64").update(status="completed", conclusion="success")
        result = self.classify(row)
        self.assertEqual(result["disposition"], "not_queued")
        self.assertFalse(result["dependency_ready"])

    def test_duplicate_input_and_unknown_fields_are_not_forwarded(self) -> None:
        with self.assertRaises(ValueError):
            observer.strict_json(b'{"observed_at":1,"observed_at":2}')
        row = fixture()
        row["unexpected"] = "PRIVATE_CANARY"
        result = self.classify(row)
        self.assertEqual(result["disposition"], "unknown")
        self.assertNotIn("PRIVATE_CANARY", json.dumps(result))

    def test_cli_reads_exact_current_git_object_without_contacting_github(self) -> None:
        head = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True, timeout=5
        ).strip()
        row = fixture()
        row["head_sha"] = head
        row["head_ref"] = "main"
        row["subject"] = {"kind": "main", "number": None, "current_head_sha": head}
        row["observed_at"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        for item in row["jobs"]:
            item["head_sha"] = head
        run = subprocess.run(
            [
                sys.executable,
                "-B",
                str(ROOT / "tools/core_aggregate_dependencies.py"),
                "--repo",
                str(ROOT),
            ],
            input=json.dumps(row),
            capture_output=True,
            text=True,
            timeout=15,
            check=True,
        )
        reported = json.loads(run.stdout)
        self.assertEqual(run.stderr, "")
        self.assertEqual(reported["disposition"], "dependency_ready")
        self.assertEqual(reported["workflow_blob"], observer.WORKFLOW_BLOB)

    @staticmethod
    def classify(row: dict[str, Any], *, now: datetime = NOW) -> dict[str, object]:
        with patch.object(
            observer,
            "read_source",
            return_value=observer.Source(HEAD, observer.WORKFLOW_BLOB, "b" * 40),
        ):
            return observer.reconcile(row, ROOT, now=now)


if __name__ == "__main__":
    unittest.main()
