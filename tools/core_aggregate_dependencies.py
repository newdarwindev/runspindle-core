#!/usr/bin/env python3
"""Report dependency readiness for exact Core Strix aggregate observations."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPOSITORY = "newdarwindev/runspindle-core"
WORKFLOW_ID = 417698608
WORKFLOW_PATH = ".github/workflows/validation.yml"
# This reviewed workflow fixes the job labels, aggregate needs and shard DAG.
# A different workflow cannot inherit these dependency claims.
WORKFLOW_BLOB = "744358f5cf2653f7bb39d38323b9331271967e7d"
AGGREGATE = "validation / strix-linux-x64"
PARTITIONS = (
    "quality",
    "component",
    "rust",
    "mutation_1",
    "mutation_2",
    "mutation_3",
    "mutation_4",
)
NEEDS = tuple("validation / " + name for name in PARTITIONS) + tuple(
    f"validation / auth_{number}" for number in range(1, 6)
)
PENDING = frozenset({"queued", "in_progress", "waiting", "pending", "requested"})
TERMINAL = frozenset(
    {
        "success",
        "failure",
        "cancelled",
        "skipped",
        "timed_out",
        "action_required",
        "neutral",
        "stale",
        "startup_failure",
    }
)
SHA = re.compile(r"[0-9a-f]{40}")
STAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")
MAX_AGE_SECONDS = 120
MAX_BYTES = 64 * 1024


class ObservationError(ValueError):
    """Internal fixed reason; never constructed from an input string."""


@dataclass(frozen=True)
class Source:
    head: str
    workflow_blob: str
    manifest_blob: str


def object_with_keys(value: object, keys: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != set(keys.split()):
        raise ObservationError("invalid_observation")
    return value


def count(value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not 0 < value < 2**63:
        raise ObservationError("invalid_observation")
    return value


def revision(value: object) -> str:
    if not isinstance(value, str) or not SHA.fullmatch(value):
        raise ObservationError("invalid_observation")
    return value


def timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not STAMP.fullmatch(value):
        raise ObservationError("invalid_observation")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ObservationError("invalid_observation") from None


def strict_json(data: bytes) -> object:
    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        object_: dict[str, Any] = {}
        for key, value in pairs:
            if key in object_:
                raise ValueError("duplicate field")
            object_[key] = value
        return object_

    if len(data) > MAX_BYTES:
        raise ValueError("oversized input")
    return json.loads(data, object_pairs_hook=unique)


def read_source(repo: Path, head: str) -> Source:
    def git(*args: str) -> bytes:
        return subprocess.check_output(
            ["git", "--no-replace-objects", "-C", str(repo), *args],
            stdin=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            env={**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_OPTIONAL_LOCKS": "0"},
        )

    revision(head)
    try:
        if git("cat-file", "-t", head).strip() != b"commit":
            raise ObservationError("exact_source_unavailable")
        workflow = git("rev-parse", f"{head}:{WORKFLOW_PATH}").decode().strip()
        if workflow != WORKFLOW_BLOB:
            raise ObservationError("unreviewed_workflow")
        manifest_ref = f"{head}:validation-partitions.json"
        manifest = strict_json(git("cat-file", "blob", manifest_ref))
        manifest_blob = revision(git("rev-parse", manifest_ref).decode().strip())
    except (OSError, UnicodeError, subprocess.SubprocessError, RecursionError):
        raise ObservationError("exact_source_unavailable") from None
    except ValueError as error:
        if isinstance(error, ObservationError):
            raise
        raise ObservationError("unreviewed_partition_manifest") from None
    if (
        not isinstance(manifest, dict)
        or type(manifest.get("schema_version")) is not int
        or manifest["schema_version"] != 1
        or not isinstance(manifest.get("partitions"), dict)
        or set(manifest["partitions"]) != set(PARTITIONS)
        or any(
            not isinstance(checks, list)
            or not checks
            or any(not isinstance(check, str) or not check for check in checks)
            for checks in manifest["partitions"].values()
        )
    ):
        raise ObservationError("unreviewed_partition_manifest")
    return Source(head, workflow, manifest_blob)


def reconcile(snapshot: object, repo: Path, *, now: datetime) -> dict[str, object]:
    """Join a bounded, complete attempt sample; never authorize or dispatch."""
    result: dict[str, object] = {
        "schema_version": 1,
        "report_only": True,
        "dependency_ready": False,
        "disposition": "unknown",
        "reason": "invalid_observation",
    }
    try:
        data = object_with_keys(
            snapshot,
            "schema_version observed_at repository workflow_id workflow_path "
            "run_id run_attempt head_sha head_ref subject jobs aggregate_job_id",
        )
        if type(data["schema_version"]) is not int or data["schema_version"] != 1:
            raise ObservationError("invalid_observation")
        if (
            data["repository"] != REPOSITORY
            or count(data["workflow_id"]) != WORKFLOW_ID
            or data["workflow_path"] != WORKFLOW_PATH
        ):
            raise ObservationError("unmatched_workflow")
        observed = timestamp(data["observed_at"])
        run_id = count(data["run_id"])
        attempt = count(data["run_attempt"])
        head = revision(data["head_sha"])
        aggregate_id = count(data["aggregate_job_id"])
        subject = object_with_keys(data["subject"], "kind number current_head_sha")
        current = revision(subject["current_head_sha"])
        if subject["kind"] == "main" and subject["number"] is None:
            expected_ref = "main"
        elif subject["kind"] == "pr":
            expected_ref = f"ci/strix-pr-{count(subject['number'])}-{head}"
        else:
            raise ObservationError("invalid_subject")
        if data["head_ref"] != expected_ref:
            raise ObservationError("mismatched_subject")
        result.update(
            observed_at=data["observed_at"],
            run_id=run_id,
            run_attempt=attempt,
            head_sha=head,
            current_head_sha=current,
            aggregate_job_id=aggregate_id,
        )
        jobs = data["jobs"]
        if not isinstance(jobs, list) or len(jobs) > len(NEEDS) + 1:
            raise ObservationError("invalid_job_inventory")
        indexed: dict[str, dict[str, object]] = {}
        job_ids: set[int] = set()
        for value in jobs:
            job = object_with_keys(
                value, "id name run_id run_attempt head_sha status conclusion"
            )
            name, status, conclusion = job["name"], job["status"], job["conclusion"]
            jid = count(job["id"])
            if (
                count(job["run_id"]) != run_id
                or count(job["run_attempt"]) != attempt
                or revision(job["head_sha"]) != head
            ):
                raise ObservationError("mixed_job_identity")
            if (
                not isinstance(name, str)
                or name not in (*NEEDS, AGGREGATE)
                or name in indexed
                or jid in job_ids
                or not isinstance(status, str)
                or (
                    status == "completed"
                    and (not isinstance(conclusion, str) or conclusion not in TERMINAL)
                )
                or (status in PENDING and conclusion is not None)
                or (status not in PENDING and status != "completed")
            ):
                raise ObservationError("invalid_job_inventory")
            job_ids.add(jid)
            indexed[name] = {
                "id": jid,
                "name": name,
                "status": status,
                "conclusion": conclusion,
            }
        aggregate = indexed.get(AGGREGATE)
        if aggregate is None or aggregate["id"] != aggregate_id:
            raise ObservationError("missing_or_mismatched_aggregate")
        result["raw_github_aggregate"] = aggregate
        if (
            now.tzinfo is None
            or not 0 <= (now - observed).total_seconds() <= MAX_AGE_SECONDS
        ):
            raise ObservationError("observation_not_fresh")
        if any(name not in indexed for name in NEEDS):
            raise ObservationError("missing_prerequisite")
        source = read_source(repo, head)
        result.update(
            workflow_blob=source.workflow_blob, manifest_blob=source.manifest_blob
        )
        failed = [
            indexed[name]
            for name in NEEDS
            if indexed[name]["status"] == "completed"
            and indexed[name]["conclusion"] != "success"
        ]
        pending = [
            indexed[name] for name in NEEDS if indexed[name]["status"] != "completed"
        ]
        result.update(failed_prerequisites=failed, pending_prerequisites=pending)
        if aggregate["status"] != "queued":
            result.update(disposition="not_queued", reason="aggregate_not_queued")
        elif current != head:
            result.update(disposition="obsolete", reason="subject_head_changed")
        elif failed:
            result.update(
                disposition="blocked", reason="terminal_prerequisite_not_success"
            )
        elif pending:
            result.update(disposition="waiting", reason="prerequisite_in_progress")
        else:
            result.update(
                disposition="dependency_ready",
                reason="all_same_attempt_prerequisites_succeeded",
                dependency_ready=True,
            )
    except ObservationError as error:
        result["reason"] = str(error)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo", type=Path, default=Path(__file__).resolve().parents[1]
    )
    args = parser.parse_args()
    try:
        snapshot = strict_json(sys.stdin.buffer.read(MAX_BYTES + 1))
    except (OSError, ValueError, RecursionError):
        snapshot = None
    print(
        json.dumps(
            reconcile(snapshot, args.repo, now=datetime.now(UTC)), sort_keys=True
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
