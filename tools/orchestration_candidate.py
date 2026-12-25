#!/usr/bin/env python3
"""Run the pinned local Core Temporal contracts as one acceptance candidate."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING or __package__:
    from tools.temporal_local_no_rebuild import (
        LocalNoRebuildError,
        remaining_seconds,
        run_after_verified_preflight,
        supervise_process_group,
        validate_no_rebuild_events,
        verify_core_candidate_parent,
        verify_temporal_inputs,
    )
else:
    from temporal_local_no_rebuild import (
        LocalNoRebuildError,
        remaining_seconds,
        run_after_verified_preflight,
        supervise_process_group,
        validate_no_rebuild_events,
        verify_core_candidate_parent,
        verify_temporal_inputs,
    )

ROOT = pathlib.Path(__file__).resolve().parents[1]
PLATFORM_COMMIT = "da937c5b08ac8c310d226b432c5c46f673699739"
PLATFORM_LANE_SHA256 = (
    "f8c2a6f698282fb1376f8fba236024d2140161bacb277d8849b45d2fa8d86cfb"
)
PLATFORM_PREPARED = pathlib.Path(
    "/srv/builds/cargo/runspindle-h02-runtime-candidate-20261207/platform-prepared-amd64"
)
PLATFORM_PREPARED_SHA256 = (
    "f0dc8ca20763bc4020f784ec8178f08ff81c2238aa31b244154784c148d9ce56"
)
CORE_PREPARED = pathlib.Path(
    "/srv/builds/cargo/core-temporal-contracts-20261209/prepared"
)
CORE_MANIFEST_SHA256 = (
    "da4fc0c187bd0c5a525938ab1452bf31e2c8c8c6e4bf4edceaf282b793471ec7"
)
BUILDER_ARCHIVE = pathlib.Path(
    "/srv/builds/runspindle-fleet-input-cache-20261202/sha256/"
    "9e872bae015df2787ef50be0a1fcd5d96b0f3f2a2f5b11414ef388f1dd61527c"
)
BUILDER_SHA256 = "9e872bae015df2787ef50be0a1fcd5d96b0f3f2a2f5b11414ef388f1dd61527c"
BUILDER_BYTES = 621462027
EXPECTED_CASES = {"retry", "cancellation", "replay", "identity"}
REQUIRED_CHECKS = {
    "concurrent_duplicate_same_job",
    "offline_pin_zero_launch",
    "delivery_conflict_denied",
    "active_revision_denied",
    "unknown_version_denied",
    "fresh_worker_and_server_database_recovery",
    "revoked_authority_no_effect",
    "same_observed_native_identity",
    "lost_reply_discover_before_retry",
    "retried_duplicate_delivery_same_job_no_duplicate_effect",
    "stale_cancel_denied",
    "cancel_ack_not_terminal",
    "completion_wins_cancel_race",
    "next_revision_after_terminal",
    "old_duplicate_original_binding",
    "cancel_during_online_observation_zero_launch",
    "history_records_online_reply_after_cancel_acceptance",
    "real_history_replay_registry_and_operations",
    "independent_launch_and_cancel_counts_and_order",
    "replay_preserves_terminal_outcomes_and_bindings",
    "history_activity_inputs_preserve_complete_execution_identity",
}
BOUND_WORKTREE_FILES = (
    ".github/workflows/orchestration-test.yml",
    "tools/orchestration_candidate.py",
    "tools/temporal_contract_receipts.py",
    "tools/test_temporal_contract_receipts.py",
    "tools/test_temporal_runtime.py",
    "tools/runtime_artifact.py",
    "tools/prepare_temporal_runtime.py",
    "specs/runtime.md",
    "docs/IMPLEMENTATION_EVIDENCE.md",
)


def digest(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def read_event_receipt(path: pathlib.Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line_number, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            events.append(
                {"type": "receipt_parse_error", "status": "failed", "line": line_number}
            )
            continue
        if not isinstance(event, dict):
            events.append(
                {"type": "receipt_parse_error", "status": "failed", "line": line_number}
            )
        else:
            events.append(event)
    return events


def require_file(path: pathlib.Path, expected_sha256: str, label: str) -> None:
    if path.is_symlink() or not path.is_file():
        raise RuntimeError(f"missing or unsafe {label}: {path}")
    if digest(path) != expected_sha256:
        raise RuntimeError(f"{label} digest mismatch: {path}")


def run_before_deadline(
    command: list[str], deadline: float, **kwargs: Any
) -> subprocess.CompletedProcess[str]:
    timeout = min(float(kwargs.pop("timeout", 30)), remaining_seconds(deadline))
    return subprocess.run(command, timeout=timeout, **kwargs)


def check_output_before_deadline(
    command: list[str], deadline: float, **kwargs: Any
) -> str:
    result = run_before_deadline(
        command, deadline, capture_output=True, check=True, **kwargs
    )
    return result.stdout


def preflight(
    platform: pathlib.Path,
    *,
    deadline: float | None = None,
    local_no_rebuild: bool = False,
) -> dict[str, Any]:
    run = (
        (lambda command, **kw: subprocess.run(command, **kw))
        if deadline is None
        else (lambda command, **kw: run_before_deadline(command, deadline, **kw))
    )
    check_output = (
        subprocess.check_output
        if deadline is None
        else (
            lambda command, **kw: check_output_before_deadline(command, deadline, **kw)
        )
    )
    platform = platform.resolve(strict=True)
    observed_commit = check_output(
        ["git", "-C", str(platform), "rev-parse", "HEAD"], text=True
    ).strip()
    if observed_commit != PLATFORM_COMMIT:
        raise RuntimeError("Platform checkout is not the approved exact main revision")
    require_file(
        platform / "tools/temporal_lane.py", PLATFORM_LANE_SHA256, "Platform lane"
    )
    require_file(
        PLATFORM_PREPARED / "prepared.json",
        PLATFORM_PREPARED_SHA256,
        "prepared Platform lane metadata",
    )
    require_file(
        CORE_PREPARED / "manifest.json", CORE_MANIFEST_SHA256, "Core candidate manifest"
    )
    require_file(BUILDER_ARCHIVE, BUILDER_SHA256, "x64 builder archive")
    if BUILDER_ARCHIVE.stat().st_size != BUILDER_BYTES:
        raise RuntimeError("x64 builder archive size mismatch")

    os.environ["RUNSPINDLE_BUILDER_ARCHIVE"] = str(BUILDER_ARCHIVE)
    sys.path.insert(0, str(ROOT))
    from tools.prepared_builder import select
    from tools.runtime_artifact import validate

    key, builder = select(require_image=True, command_runner=check_output)
    if key != "linux/x86_64":
        raise RuntimeError(f"candidate requires native x64 builder, found {key}")
    if (
        builder["builder_image_id"]
        != "sha256:58997199116d9c2d765803753fce17a910d9b1c0f92b8c1519b5e9f64d1dbdcb"
    ):
        raise RuntimeError("builder image ID differs from Core #94 receipt")
    manifest = validate(
        ROOT,
        CORE_PREPARED,
        candidate_manifest=CORE_PREPARED / "manifest.json",
        runner=run,
        inspect_image=not local_no_rebuild,
        inspect_binary=not local_no_rebuild,
    )
    if (
        manifest["image_id"]
        != "sha256:e4877c46237ac3a904015d41412ec982771d38e36b95d5105b9acf423d29c4c1"
    ):
        raise RuntimeError("Core runtime candidate image ID changed")
    return {
        "status": "passed",
        "core_working_file_sha256": {
            name: digest(ROOT / name) for name in BOUND_WORKTREE_FILES
        },
        "platform_commit": observed_commit,
        "platform_lane_sha256": PLATFORM_LANE_SHA256,
        "platform_prepared_manifest_sha256": PLATFORM_PREPARED_SHA256,
        "core_candidate_manifest_sha256": CORE_MANIFEST_SHA256,
        "core_candidate_image_id": manifest["image_id"],
        "builder_archive_path": str(BUILDER_ARCHIVE),
        "builder_archive_size_bytes": BUILDER_BYTES,
        "builder_archive_sha256": BUILDER_SHA256,
        "builder_image_id": builder["builder_image_id"],
    }


def verify_harness(
    report: dict[str, Any], core_commit: str, *, local_no_rebuild: bool = False
) -> list[dict[str, Any]]:
    if report.get("status") != "passed" or report.get("cleanup") != "passed":
        raise RuntimeError("harness status or lane cleanup receipt failed")
    if report.get("live_acceptance") != "not_run":
        raise RuntimeError("offline candidate must not claim live acceptance")
    core = report.get("core_temporal_contracts", {})
    if core.get("core_base_commit") != core_commit:
        raise RuntimeError("harness report is not bound to the current Core commit")
    if core.get("status") != "passed" or core.get("live_acceptance") != "not_run":
        raise RuntimeError("Core contract receipt status is invalid")
    if not REQUIRED_CHECKS.issubset(set(report.get("checks", []))):
        raise RuntimeError("one or more required Temporal readback checks are missing")
    if local_no_rebuild:
        local = report.get("local_no_rebuild")
        if (
            not isinstance(local, dict)
            or local.get("status") != "passed"
            or local.get("policy_qualification")
            != "not_claimed; Platform remains linux/arm64-only"
            or local.get("live_acceptance") != "not_run"
        ):
            raise RuntimeError(
                "local no-rebuild receipt or qualification boundary is invalid"
            )
        try:
            validate_no_rebuild_events(local.get("events", []))
        except LocalNoRebuildError as exc:
            raise RuntimeError(str(exc)) from exc
    if core.get("platform_commit") != PLATFORM_COMMIT:
        raise RuntimeError("harness Platform commit differs from the pinned candidate")
    if core.get("platform_lane_sha256") != PLATFORM_LANE_SHA256:
        raise RuntimeError("harness Platform lane source digest differs from the pin")
    if core.get("platform_prepared_manifest_sha256") != PLATFORM_PREPARED_SHA256:
        raise RuntimeError("harness Platform prepared digest differs from the pin")
    if core.get("candidate_manifest_sha256") != CORE_MANIFEST_SHA256:
        raise RuntimeError(
            "harness Core candidate manifest digest differs from the pin"
        )
    if (
        core.get("image_id")
        != "sha256:e4877c46237ac3a904015d41412ec982771d38e36b95d5105b9acf423d29c4c1"
    ):
        raise RuntimeError(
            "harness Core runtime image differs from the pinned candidate"
        )
    archive = core.get("builder_archive", {})
    if (
        archive.get("size_bytes") != BUILDER_BYTES
        or archive.get("sha256") != BUILDER_SHA256
        or archive.get("config_image_id")
        != "sha256:58997199116d9c2d765803753fce17a910d9b1c0f92b8c1519b5e9f64d1dbdcb"
        or archive.get("matches_core_94_receipt") is not True
        or archive.get("root_guest_image") is not False
    ):
        raise RuntimeError("builder archive bytes/receipt do not match Core #94")
    cases = core.get("cases")
    if (
        not isinstance(cases, list)
        or len(cases) != len(EXPECTED_CASES)
        or any(not isinstance(case, dict) for case in cases)
        or Counter(case.get("case") for case in cases)
        != Counter({name: 1 for name in EXPECTED_CASES})
    ):
        raise RuntimeError("one or more required per-case receipts are missing")
    for case in cases:
        if case.get("status") != "passed":
            raise RuntimeError(f"{case.get('case')} case did not pass")
        if case.get("cleanup") != "verified_at_lane_teardown":
            raise RuntimeError(f"{case.get('case')} cleanup receipt is missing")
        if not case.get("positive_control") or not case.get("negative_control"):
            raise RuntimeError(f"{case.get('case')} control receipt is missing")
        if type(case.get("deadline_seconds")) is not int or not (
            1 <= case["deadline_seconds"] <= 60
        ):
            raise RuntimeError(
                f"{case.get('case')} deadline receipt is missing or too large"
            )
    retry = next(c for c in cases if c["case"] == "retry")
    cancellation = next(c for c in cases if c["case"] == "cancellation")
    for receipt, field, expected_count in (
        (report, "launch_count", 2),
        (report, "cancel_count", 1),
        (retry, "launch_count_before_and_after_recovery", 1),
        (retry, "launch_count_after_duplicate_retry", 1),
        (cancellation, "pre_dispatch_orphan_launches", 0),
        (cancellation, "accepted_cancel_effect_count", 1),
    ):
        count = receipt.get(field)
        if type(count) is not int or count != expected_count:
            raise RuntimeError(f"incorrect effect count: {field}")
    replay = next(c for c in cases if c["case"] == "replay")
    count_before = replay.get("peer_event_count_before_replay")
    count_after = replay.get("peer_event_count_after_replay")
    if (
        type(count_before) is not int
        or type(count_after) is not int
        or count_before < report["launch_count"] + report["cancel_count"]
        or count_before != count_after
    ):
        raise RuntimeError("replay repeated peer effects")
    outcomes = replay.get("expected_and_observed_outcomes", {})
    identity = next(c for c in cases if c["case"] == "identity")
    histories = identity.get("history_bindings")

    # Mirror runtime::child_id independently of IDs supplied by the receipt.
    def job_id(task: str, revision: int) -> str:
        return "job-" + hashlib.sha256(f"{task}\n{revision}".encode()).hexdigest()

    retry_id = job_id("task-1", 1)
    race_id = job_id("task-race", 1)
    expected_history = {
        ("task-1", 1, "operation-1"): "observed_completed",
        ("task-1", 2, "operation-2"): "observed_completed",
        ("task-race", 1, "race-operation"): "observed_cancelled",
    }
    expected_outcomes = {
        job_id(task, revision): state
        for (task, revision, _), state in expected_history.items()
    }
    if (
        retry.get("retry_status") != "duplicate_delivery"
        or retry.get("retry_job_id") != retry_id
        or not isinstance(histories, dict)
        or outcomes != expected_outcomes
        or set(histories) != set(expected_outcomes)
        or identity.get("post_replay_snapshots_equal") is not True
    ):
        raise RuntimeError("execution identity/replay readback is missing")
    sys.path.insert(0, str(ROOT))
    from tools.temporal_contract_receipts import (
        complete_binding,
        equal_complete_bindings,
    )

    for task, revision, operation in expected_history:
        binding = histories[job_id(task, revision)]
        if not complete_binding(binding):
            raise RuntimeError("history execution identity binding is incomplete")
        if (
            binding["task_id"] != task
            or binding["revision"] != revision
            or binding["operation_id"] != operation
            or binding["policy_revision"] != "policy-1"
            or binding["host_id"] != "offline-selected-host"
            or binding["workspace_id"] != "selected-workspace"
            or binding["lease_epoch"] != 1
        ):
            raise RuntimeError("history execution identity binding changed")

    race = report.get("race_observations")
    if not isinstance(race, dict):
        raise RuntimeError("missing cancellation observations")
    held = race.get("before_release")
    reply = race.get("online_reply_after_release")
    order = race.get("temporal_history_order")
    if (
        not isinstance(held, dict)
        or not isinstance(reply, dict)
        or not isinstance(order, dict)
    ):
        raise RuntimeError("incomplete cancellation observations")
    accepted = order.get("cancel_update_accepted_event")
    completed = order.get("online_activity_completed_event")
    if (
        held.get("cancellation") != "requested"
        or held.get("state") != "scheduled"
        or reply.get("status") != "online"
        or type(accepted) is not int
        or type(completed) is not int
        or not 0 < accepted < completed
    ):
        raise RuntimeError("cancellation history order or held observation is invalid")
    for observation in (held, reply):
        if (
            observation.get("native_session_id", "") is not None
            or not complete_binding(observation.get("binding"))
            or observation["binding"] != histories[race_id]
        ):
            raise RuntimeError("pre-dispatch cancellation changed execution identity")
    try:
        observed = equal_complete_bindings(
            retry.get("binding"), identity.get("binding")
        )
        if observed != histories[retry_id]:
            raise RuntimeError("retry binding differs from the original history")
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    return cases


def run_fixture_supervisor(mode: str, marker_path: pathlib.Path) -> int:
    """Exercise the entry point supervisor with inert Python children only."""
    marker = repr(str(marker_path))
    if mode == "positive":
        code = "import time; time.sleep(.05)"
        deadline, grace, final_wait = time.monotonic() + 2, 0.2, 0.2
    elif mode == "timeout":
        code = f"import signal,time,pathlib,sys; signal.signal(signal.SIGTERM,lambda *_:(pathlib.Path({marker}).write_text('cleanup-receipt'),sys.exit(0))); time.sleep(10)"
        deadline, grace, final_wait = time.monotonic() + 0.15, 1, 0.2
    else:
        code = "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(10)"
        deadline, grace, final_wait = time.monotonic() + 0.15, 0.1, 0.2
    result = supervise_process_group(
        [sys.executable, "-c", code],
        deadline=deadline,
        cleanup_grace=grace,
        final_wait=final_wait,
    )
    expected = {
        "positive": "completed",
        "timeout": "deadline_expired",
        "stubborn": "failed_cleanup_fallback",
    }[mode]
    record = {
        "fixture_mode": mode,
        "expected": expected,
        "observed": result,
        "cleanup_receipt": marker_path.read_text() if marker_path.exists() else None,
    }
    print(json.dumps(record, sort_keys=True))
    if result.get("status") != expected:
        return 1
    if mode == "timeout" and record["cleanup_receipt"] != "cleanup-receipt":
        return 1
    if mode == "stubborn" and result.get("reaped") is not True:
        return 1
    return 0


def write_receipt(path: pathlib.Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        json.dump(payload, stream, indent=2)
        stream.write("\n")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--platform", type=pathlib.Path)
    parser.add_argument("--report", type=pathlib.Path)
    parser.add_argument("--preflight-only", action="store_true")
    parser.add_argument(
        "--local-no-rebuild",
        action="store_true",
        help="local-only, exact pinned image reuse; never enabled by default CI",
    )
    parser.add_argument(
        "--prior-local-receipt",
        type=pathlib.Path,
        help="exact prior offline receipt anchoring the prepared image inputs",
    )
    parser.add_argument(
        "--fixture-supervisor",
        choices=("positive", "timeout", "stubborn"),
        help="exercise only process supervision with an inert Python child",
    )
    parser.add_argument(
        "--fixture-marker", type=pathlib.Path, help="temporary fixture receipt path"
    )
    args = parser.parse_args()
    if args.fixture_supervisor:
        if args.fixture_marker is None:
            parser.error("--fixture-supervisor requires --fixture-marker")
        return run_fixture_supervisor(args.fixture_supervisor, args.fixture_marker)
    if args.platform is None or args.report is None:
        parser.error(
            "--platform and --report are required outside fixture-supervisor mode"
        )
    local_deadline = time.monotonic() + 600 if args.local_no_rebuild else None
    event_receipt = args.report.with_suffix(args.report.suffix + ".events.jsonl")
    receipt: dict[str, Any] = {
        "schema_version": 1,
        "status": "failed",
        "evidence_class": "offline_candidate",
        "live_acceptance": "not_run",
        "core_commit": None,
    }
    try:
        receipt["core_commit"] = (
            check_output_before_deadline(
                ["git", "-C", str(ROOT), "rev-parse", "HEAD"], local_deadline, text=True
            ).strip()
            if local_deadline is not None
            else subprocess.check_output(
                ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
            ).strip()
        )
        if local_deadline is not None:
            if args.preflight_only:
                raise RuntimeError(
                    "local no-rebuild fixture mode cannot be combined with preflight-only"
                )
            if (
                os.environ.get("CI", "").lower() == "true"
                or os.environ.get("GITHUB_ACTIONS", "").lower() == "true"
            ):
                raise RuntimeError("local no-rebuild mode is disabled in CI")
            if os.environ.get("RUNSPINDLE_TEMPORAL_RETAIN", "0") != "0":
                raise RuntimeError(
                    "local no-rebuild mode requires diagnostics retention to remain disabled"
                )
            if args.prior_local_receipt is None:
                raise RuntimeError(
                    "local no-rebuild mode requires the exact prior local receipt"
                )
            verify_core_candidate_parent(
                ROOT,
                runner=(
                    lambda command, **kw: run_before_deadline(
                        command, local_deadline, **kw
                    )
                ),
            )
            if args.report.exists() or event_receipt.exists():
                raise RuntimeError("local report or event receipt already exists")
        receipt["preflight"] = preflight(
            args.platform,
            deadline=local_deadline,
            local_no_rebuild=args.local_no_rebuild,
        )
        if local_deadline is not None:
            receipt["local_no_rebuild_preflight"] = verify_temporal_inputs(
                args.platform,
                PLATFORM_PREPARED,
                args.prior_local_receipt,
                runner=(
                    lambda command, **kw: run_before_deadline(
                        command, local_deadline, **kw
                    )
                ),
            )
        if args.preflight_only:
            receipt["status"] = "passed"
            receipt["controls"] = {"positive": "all pinned inputs verified"}
            write_receipt(args.report, receipt)
            print(json.dumps(receipt, sort_keys=True))
            return 0
        with tempfile.TemporaryDirectory(prefix="core-temporal-harness-") as tmp:
            harness_report = pathlib.Path(tmp) / "harness.json"
            command = [
                sys.executable,
                str(ROOT / "tools/test_temporal_runtime.py"),
                "--platform",
                str(args.platform.resolve()),
                "--platform-prepared",
                str(PLATFORM_PREPARED),
                "--core-prepared",
                str(CORE_PREPARED),
                "--candidate-manifest",
                str(CORE_PREPARED / "manifest.json"),
                "--builder-archive",
                str(BUILDER_ARCHIVE),
                "--report",
                str(harness_report),
            ]
            if args.local_no_rebuild:
                event_receipt.parent.mkdir(parents=True, exist_ok=True)
                command.extend(
                    [
                        "--local-no-rebuild",
                        "--local-event-receipt",
                        str(event_receipt),
                        "--prior-local-receipt",
                        str(args.prior_local_receipt.resolve(strict=True)),
                        "--deadline-monotonic",
                        str(local_deadline),
                        "--local-run-id",
                        uuid.uuid4().hex,
                    ]
                )
            if local_deadline is not None:
                supervised = run_after_verified_preflight(
                    lambda: verify_temporal_inputs(
                        args.platform,
                        PLATFORM_PREPARED,
                        args.prior_local_receipt,
                        runner=(
                            lambda command, **kw: run_before_deadline(
                                command, local_deadline, **kw
                            )
                        ),
                    ),
                    lambda _: supervise_process_group(command, deadline=local_deadline),
                )
                receipt["supervisor"] = supervised
                completed_returncode = supervised.get("returncode")
                if supervised.get("status") != "completed" or completed_returncode != 0:
                    receipt["harness_exit_code"] = completed_returncode
                    if event_receipt.is_file():
                        receipt["local_no_rebuild_events"] = read_event_receipt(
                            event_receipt
                        )
                    raise RuntimeError(
                        "supervised Temporal contract harness failed or timed out"
                    )
            else:
                completed = subprocess.run(command, check=False)
                completed_returncode = completed.returncode
            if not args.local_no_rebuild and completed_returncode != 0:
                raise RuntimeError("real Temporal contract harness failed")
            harness = json.loads(harness_report.read_text())
        cases = verify_harness(
            harness, receipt["core_commit"], local_no_rebuild=args.local_no_rebuild
        )
        receipt.update(
            {
                "status": "passed",
                "harness": harness,
                "cases": [
                    {"case": c["case"], "status": c["status"], "cleanup": c["cleanup"]}
                    for c in cases
                ],
            }
        )
        if args.local_no_rebuild:
            receipt["local_no_rebuild"] = {
                "status": "passed",
                "policy_qualification": "not_claimed; Platform remains linux/arm64-only",
                "live_acceptance": "not_run",
                "event_receipt": str(event_receipt),
                "event_receipt_sha256": digest(event_receipt),
            }
        write_receipt(args.report, receipt)
        print(json.dumps(receipt, sort_keys=True))
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        receipt["failure"] = f"{type(exc).__name__}: {exc}"
        if (
            args.local_no_rebuild
            and event_receipt.is_file()
            and "local_no_rebuild_events" not in receipt
        ):
            receipt["local_no_rebuild_events"] = read_event_receipt(event_receipt)
        try:
            write_receipt(args.report, receipt)
        except FileExistsError:
            pass
        print(json.dumps(receipt, sort_keys=True), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
