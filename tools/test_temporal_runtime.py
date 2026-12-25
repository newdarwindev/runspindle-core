#!/usr/bin/env python3
"""Actual SDK/Temporal development recovery with independent synthetic peer ledger."""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import copy
import hashlib
import importlib.util
import json
import os
import pathlib
import subprocess
import tempfile
import time
import uuid
from typing import TYPE_CHECKING, Any, Callable, Literal, TypeVar, overload

if TYPE_CHECKING or __package__:
    from tools.prepared_builder import select as select_prepared_builder
    from tools.runtime_artifact import validate
    from tools.temporal_contract_receipts import observed_history_binding
    from tools.temporal_local_no_rebuild import (
        CLI_BINARY_SHA256,
        CLI_LICENSE_SHA256,
        PLATFORM_IMAGE_ID,
        LocalDockerObserver,
        LocalNoRebuildError,
        confirmed_absent,
        validate_no_rebuild_events,
        verify_core_candidate_parent,
        verify_temporal_inputs,
    )
else:
    from prepared_builder import select as select_prepared_builder
    from runtime_artifact import validate
    from temporal_contract_receipts import observed_history_binding
    from temporal_local_no_rebuild import (
        CLI_BINARY_SHA256,
        CLI_LICENSE_SHA256,
        PLATFORM_IMAGE_ID,
        LocalDockerObserver,
        LocalNoRebuildError,
        confirmed_absent,
        validate_no_rebuild_events,
        verify_core_candidate_parent,
        verify_temporal_inputs,
    )

_T = TypeVar("_T")


ROOT = pathlib.Path(__file__).resolve().parents[1]


def check(value: object, message: str) -> None:
    if not value:
        raise AssertionError(message)


def test(
    platform: str | pathlib.Path,
    platform_prepared: str | pathlib.Path,
    core_prepared: str | pathlib.Path,
    candidate_manifest: str | pathlib.Path | None = None,
    builder_archive: str | pathlib.Path | None = None,
    local_observer: LocalDockerObserver | None = None,
) -> dict[str, Any]:
    spec = importlib.util.spec_from_file_location(
        "temporal_lane", pathlib.Path(platform) / "tools/temporal_lane.py"
    )
    if spec is None:
        raise RuntimeError("Cannot load the pinned Platform lane")
    # The external lane is loaded from the verified Platform checkout.
    lane_module: Any = importlib.util.module_from_spec(spec)
    exec(
        compile(
            (pathlib.Path(platform) / "tools/temporal_lane.py").read_bytes(),
            str(pathlib.Path(platform) / "tools/temporal_lane.py"),
            "exec",
        ),
        lane_module.__dict__,
    )
    if local_observer is not None:
        observer = local_observer
        if TYPE_CHECKING:
            # Only the lifecycle hooks and resource names used by this subclass.
            class OriginalLane:
                network: str
                volume: str
                server: str

                def __init__(self, *args: object, **kwargs: object) -> None: ...
                def close(self) -> None: ...
        else:
            OriginalLane = lane_module.Lane

        def reuse_only_verified_image(
            binary: bytes, license_bytes: bytes, architecture: str
        ) -> str:
            if (
                architecture != "amd64"
                or hashlib.sha256(binary).hexdigest() != CLI_BINARY_SHA256
                or hashlib.sha256(license_bytes).hexdigest() != CLI_LICENSE_SHA256
            ):
                raise LocalNoRebuildError(
                    "local no-rebuild image inputs differ from pinned amd64 bytes"
                )
            inspected = observer.docker(
                "image",
                "inspect",
                "--format",
                "{{.Id}}",
                PLATFORM_IMAGE_ID,
                timeout=30,
                check=True,
            )
            if inspected.stdout.strip() != PLATFORM_IMAGE_ID:
                raise LocalNoRebuildError(
                    "local Temporal image config digest differs from its exact pin"
                )
            observer._write(
                {
                    "type": "image_reuse",
                    "image_id": PLATFORM_IMAGE_ID,
                    "architecture": "amd64",
                    "status": "verified_no_build",
                }
            )
            return PLATFORM_IMAGE_ID

        class LocalNoRebuildLane(OriginalLane):
            def __init__(self, *args: object, **kwargs: object) -> None:
                super().__init__(*args, **kwargs)
                observer.track_lane(
                    network=self.network, volume=self.volume, server=self.server
                )
                self._local_cleanup_finished = False

            def close(self) -> None:
                if self._local_cleanup_finished:
                    return
                observer.begin_cleanup()
                error = None
                try:
                    super().close()
                except BaseException as exc:
                    error = exc
                    observer._write(
                        {
                            "type": "cleanup_error",
                            "kind": "lane",
                            "name": self.server,
                            "status": "lane_close_failed",
                            "error_type": type(exc).__name__,
                        }
                    )
                try:
                    observer.verify_after_cleanup()
                except BaseException as exc:
                    if error is None:
                        error = exc
                self._local_cleanup_finished = True
                if error is not None:
                    raise error

        lane_module.Lane = LocalNoRebuildLane
        lane_module.docker = observer.docker
        lane_module.build_verified_image = reuse_only_verified_image
    manifest = validate(
        ROOT,
        core_prepared,
        candidate_manifest=candidate_manifest,
        inspect_image=local_observer is None,
        inspect_binary=local_observer is None,
    )
    archive_path = (
        pathlib.Path(builder_archive).resolve(strict=True) if builder_archive else None
    )
    archive_receipt = None
    if archive_path is not None:
        previous = os.environ.get("RUNSPINDLE_BUILDER_ARCHIVE")
        os.environ["RUNSPINDLE_BUILDER_ARCHIVE"] = str(archive_path)
        try:
            _, selected_builder = select_prepared_builder(
                engine="linux x86_64", require_image=False
            )
        finally:
            if previous is None:
                os.environ.pop("RUNSPINDLE_BUILDER_ARCHIVE", None)
            else:
                os.environ["RUNSPINDLE_BUILDER_ARCHIVE"] = previous
        check(
            selected_builder["builder_image_id"] == manifest["builder_image_id"],
            "verified archive config differs from prepared runtime builder",
        )
        archive_hash = hashlib.sha256()
        with archive_path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1048576), b""):
                archive_hash.update(chunk)
        actual_archive_hash = archive_hash.hexdigest()
        check(
            archive_path.stat().st_size == 621462027,
            "builder archive size differs from Core #94 receipt",
        )
        check(
            actual_archive_hash
            == "9e872bae015df2787ef50be0a1fcd5d96b0f3f2a2f5b11414ef388f1dd61527c",
            "builder archive digest differs from Core #94 receipt",
        )
        check(
            selected_builder["builder_image_id"]
            == "sha256:58997199116d9c2d765803753fce17a910d9b1c0f92b8c1519b5e9f64d1dbdcb",
            "builder config image differs from Core #94 receipt",
        )
        archive_receipt = {
            "path": str(archive_path),
            "size_bytes": archive_path.stat().st_size,
            "sha256": actual_archive_hash,
            "config_image_id": selected_builder["builder_image_id"],
            "expected_size_bytes": int(selected_builder["archive_bytes"]),
            "expected_sha256": selected_builder["closure_sha256"],
            "matches_core_94_receipt": True,
            "core_94_receipt": "https://github.com/newdarwindev/runspindle-core/blob/d2755b2c8c24a75bc7b2830526e63b7081c0b3e3/docs/runtime-preparation-run-20261207.json",
            "root_guest_image": False,
        }
    for rel, digest in manifest["source_hashes"].items():
        check(
            hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == digest,
            "prepared runtime source mismatch",
        )
    image = manifest["image_id"]
    checks: list[str] = []
    contract_receipts: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="runspindle-core-") as tmp:
        directory = pathlib.Path(tmp)
        # The isolated lane drops every container capability and may map its
        # root user to an unprivileged host UID. This directory contains only
        # synthetic fixture data and independent test receipts.
        os.chmod(directory, 0o777)
        mounts = [{"source": str(directory), "target": "/effects", "read_only": False}]
        a = {
            "version": "runspindle.runtime.v1",
            "delivery_namespace": "synthetic",
            "delivery_id": "delivery-1",
            "task_id": "task-1",
            "revision": 1,
            "predecessor_revision": None,
            "operation_id": "operation-1",
            "normalized_digest": "a" * 64,
            "policy_revision": "policy-1",
            "host_id": "offline-selected-host",
            "workspace_id": "selected-workspace",
            "lease_epoch": 1,
            "grant_ref": "grant-1",
        }
        binding = {
            k: a[k]
            for k in [
                "task_id",
                "revision",
                "operation_id",
                "policy_revision",
                "host_id",
                "workspace_id",
                "lease_epoch",
            ]
        }
        scripts: list[dict[str, Any]] = [
            {
                "admission": copy.deepcopy(a),
                "authorized": True,
                "online": False,
                "native_session_id": "actual-peer-session",
                "launch_lost_reply": True,
                "crash_after_launch": True,
                "terminal": None,
                "cancel_acknowledged": True,
            }
        ]

        def write_scripts() -> None:
            path = directory / "script.next"
            path.write_text(json.dumps(scripts))
            path.replace(directory / "script.json")

        write_scripts()

        def events() -> list[dict[str, Any]]:
            p = directory / "calls.jsonl"
            if not p.exists():
                return []
            # Every line is an independently fsynced activity-port request, without provider data.
            return [json.loads(line) for line in p.read_text().splitlines()]

        with lane_module.Lane(platform_prepared) as lane:

            @overload
            def client(
                command: dict[str, Any], fail: Literal[False] = False
            ) -> dict[str, Any]: ...
            @overload
            def client(
                command: dict[str, Any], fail: Literal[True]
            ) -> subprocess.CompletedProcess[str]: ...
            def client(
                command: dict[str, Any], fail: bool = False
            ) -> dict[str, Any] | subprocess.CompletedProcess[str]:
                name = f"command-{uuid.uuid4().hex}.json"
                (directory / name).write_text(json.dumps(command))
                result = lane.run_client(
                    image,
                    ["client", "http://temporal:7233", f"/effects/{name}"],
                    mounts=mounts,
                    deadline=25,
                )
                if fail:
                    completed: subprocess.CompletedProcess[str] = result
                    return completed
                response: dict[str, Any] = json.loads(result.stdout)
                return response

            def poll(predicate: Callable[[], _T | None], timeout: float = 25) -> _T:
                deadline = time.monotonic() + timeout
                last = None
                while time.monotonic() < deadline:
                    try:
                        last = predicate()
                        if last:
                            return last
                    except (subprocess.CalledProcessError, json.JSONDecodeError):
                        pass
                    time.sleep(0.1)
                raise AssertionError(f"poll deadline exceeded; last={last!r}")

            worker = lane.spawn_client(
                image, ["worker", "http://temporal:7233", "/effects"], mounts=mounts
            )
            client({"command": "start", "registry_id": "registry-v1"})
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                replies = list(
                    pool.map(
                        lambda _: client(
                            {
                                "command": "admit",
                                "registry_id": "registry-v1",
                                "admission": a,
                            }
                        ),
                        range(2),
                    )
                )
            job = "job-" + hashlib.sha256(b"task-1\n1").hexdigest()
            check(
                {r["job_id"] for r in replies} == {job},
                "concurrent delivery returned different jobs",
            )
            check(
                sorted(r["status"] for r in replies)
                == ["admitted", "duplicate_delivery"],
                "concurrent admission not serialized",
            )
            poll(lambda: any(e["action"] == "observe_host" for e in events()))
            check(
                not list(directory.glob("effect-*.json")),
                "offline selected host caused effect",
            )
            checks += ["concurrent_duplicate_same_job", "offline_pin_zero_launch"]
            conflict = copy.deepcopy(a)
            conflict["host_id"] = "alternate-host"
            scripts.append({**scripts[0], "admission": conflict})
            write_scripts()
            check(
                client(
                    {
                        "command": "admit",
                        "registry_id": "registry-v1",
                        "admission": conflict,
                    }
                )["status"]
                == "delivery_conflict",
                "conflicting delivery accepted",
            )
            revision = copy.deepcopy(a)
            revision.update(
                delivery_id="delivery-2",
                revision=2,
                predecessor_revision=1,
                operation_id="operation-2",
            )
            scripts.append(
                {
                    **scripts[0],
                    "admission": revision,
                    "online": True,
                    "crash_after_launch": False,
                    "terminal": "completed",
                }
            )
            write_scripts()
            check(
                client(
                    {
                        "command": "admit",
                        "registry_id": "registry-v1",
                        "admission": revision,
                    }
                )["status"]
                == "predecessor_active",
                "active predecessor superseded",
            )
            malformed = copy.deepcopy(a)
            malformed["version"] = "unsupported"
            check(
                client(
                    {
                        "command": "admit",
                        "registry_id": "registry-v1",
                        "admission": malformed,
                    }
                )["status"]
                == "invalid",
                "unknown version accepted",
            )
            checks += [
                "delivery_conflict_denied",
                "active_revision_denied",
                "unknown_version_denied",
            ]
            scripts[0]["online"] = True
            write_scripts()
            receipt = directory / f"effect-{job}.json"
            poll(receipt.exists)
            poll(
                lambda: lane_module.docker(
                    "inspect",
                    worker,
                    "--format",
                    "{{.State.ExitCode}}",
                    timeout=30,
                    check=True,
                ).stdout.strip()
                == "93"
            )
            check(
                sum(e["action"] == "launch" for e in events()) == 1,
                "launch effect count before recovery",
            )
            scripts[0].update(crash_after_launch=False, authorized=False)
            write_scripts()
            lane.restart()
            worker2 = lane.spawn_client(
                image, ["worker", "http://temporal:7233", "/effects"], mounts=mounts
            )
            poll(
                lambda: client({"command": "operation", "job_id": job})["state"]
                == "unknown"
            )
            before = sum(e["action"] == "launch" for e in events())
            check(before == 1, "revoked authority re-launched effect after restart")
            revoked_launch_count = before
            scripts[0]["authorized"] = True
            write_scripts()
            snap = poll(
                lambda: (
                    s
                    if (s := client({"command": "operation", "job_id": job}))[
                        "native_session_id"
                    ]
                    == "actual-peer-session"
                    else None
                )
            )
            check(snap["binding"] == binding, "native discovery changed binding")
            check(
                sum(e["action"] == "launch" for e in events()) == 1,
                "lost launch reply blindly retried",
            )
            duplicate_retry = client(
                {"command": "admit", "registry_id": "registry-v1", "admission": a}
            )
            check(
                duplicate_retry["status"] == "duplicate_delivery"
                and duplicate_retry["job_id"] == job,
                "retried delivery did not return the original job identity",
            )
            check(
                sum(e["action"] == "launch" for e in events()) == 1,
                "retried delivery duplicated peer effect",
            )
            checks += [
                "fresh_worker_and_server_database_recovery",
                "revoked_authority_no_effect",
                "same_observed_native_identity",
                "lost_reply_discover_before_retry",
            ]
            checks += ["retried_duplicate_delivery_same_job_no_duplicate_effect"]
            contract_receipts.append(
                {
                    "case": "retry",
                    "status": "passed",
                    "negative_control": "revoked authority caused zero new launch; conflicting binding denied",
                    "positive_control": "lost launch reply reconciled, then duplicate delivery retry returned original job",
                    "retry_status": duplicate_retry["status"],
                    "retry_job_id": duplicate_retry["job_id"],
                    "launch_count_before_and_after_recovery": revoked_launch_count,
                    "launch_count_after_duplicate_retry": sum(
                        e["action"] == "launch" for e in events()
                    ),
                    "binding": snap["binding"],
                    "deadline_seconds": 25,
                    "cleanup": "verified_at_lane_teardown",
                    "evidence_class": "real_temporal_with_scoped_synthetic_peer",
                }
            )
            wrong = copy.deepcopy(binding)
            wrong["lease_epoch"] = 2
            check(
                client({"command": "cancel", "job_id": job, "binding": wrong})[
                    "accepted"
                ]
                is False,
                "stale cancellation accepted",
            )
            check(
                client({"command": "cancel", "job_id": job, "binding": binding})[
                    "accepted"
                ]
                is True,
                "bound cancellation denied",
            )
            cancel = poll(
                lambda: (
                    s
                    if (s := client({"command": "operation", "job_id": job}))[
                        "cancellation"
                    ]
                    == "acknowledged"
                    else None
                )
            )
            check(cancel["state"] == "acknowledged", "cancel ack treated as terminal")
            check(
                sum(e["action"] == "cancel" for e in events()) == 1,
                "duplicate cancellation effect",
            )
            # Completion wins a cancellation race; retain actual observed outcome.
            scripts[0]["terminal"] = "completed"
            write_scripts()
            terminal = poll(
                lambda: (
                    s
                    if (s := client({"command": "operation", "job_id": job}))["state"]
                    == "observed_completed"
                    else None
                )
            )
            check(
                terminal["cancellation"] == "observed_terminal",
                "actual terminal race lost",
            )
            checks += [
                "stale_cancel_denied",
                "cancel_ack_not_terminal",
                "completion_wins_cancel_race",
            ]
            cancel_effect_count = sum(e["action"] == "cancel" for e in events())
            poll(
                lambda: bool(
                    client({"command": "registry", "registry_id": "registry-v1"})[
                        "terminal"
                    ]
                )
            )
            check(
                client(
                    {
                        "command": "admit",
                        "registry_id": "registry-v1",
                        "admission": revision,
                    }
                )["status"]
                == "admitted",
                "next explicit revision after terminal denied",
            )
            job2 = "job-" + hashlib.sha256(b"task-1\n2").hexdigest()
            job2_terminal = poll(
                lambda: (
                    s
                    if (s := client({"command": "operation", "job_id": job2}))["state"]
                    == "observed_completed"
                    else None
                )
            )
            check(
                client(
                    {"command": "admit", "registry_id": "registry-v1", "admission": a}
                )["job_id"]
                == job,
                "old duplicate replaced by current revision",
            )
            checks += ["next_revision_after_terminal", "old_duplicate_original_binding"]
            # Hold an online host observation while a concurrent cancel update arrives.
            race = copy.deepcopy(a)
            race.update(
                task_id="task-race",
                delivery_id="race-delivery",
                operation_id="race-operation",
            )
            scripts.append(
                {
                    **scripts[0],
                    "admission": race,
                    "authorized": True,
                    "online": True,
                    "terminal": None,
                    "observe_barrier": True,
                }
            )
            write_scripts()
            race_job = "job-" + hashlib.sha256(b"task-race\n1").hexdigest()
            check(
                client(
                    {
                        "command": "admit",
                        "registry_id": "registry-v1",
                        "admission": race,
                    }
                )["status"]
                == "admitted",
                "race admission failed",
            )
            poll(
                lambda: any(
                    e["action"] == "observe_host"
                    and e["admission"]["task_id"] == "task-race"
                    for e in events()
                )
            )
            race_binding = {k: race[k] for k in binding}
            check(
                client(
                    {"command": "cancel", "job_id": race_job, "binding": race_binding}
                )["accepted"],
                "cancel-during-observe rejected",
            )
            held = client({"command": "operation", "job_id": race_job})
            check(
                held["cancellation"] == "requested" and held["state"] == "scheduled",
                "cancel request was not recorded while online reply held",
            )
            release = directory / f"observe-release-{race_job}.json"
            temporary_release = directory / f"observe-release-{race_job}.next"
            with temporary_release.open("w") as f:
                json.dump(race_binding, f)
                f.flush()
                os.fsync(f.fileno())
            temporary_release.replace(release)
            returned = directory / f"observe-returned-{race_job}.json"
            online_reply = poll(
                lambda: json.loads(returned.read_text()) if returned.exists() else None
            )
            check(
                online_reply["status"] == "online"
                and online_reply["binding"] == race_binding,
                "held online reply was not independently observed after release",
            )
            stopped = poll(
                lambda: (
                    s
                    if (s := client({"command": "operation", "job_id": race_job}))[
                        "state"
                    ]
                    == "observed_cancelled"
                    else None
                )
            )
            check(
                stopped["native_session_id"] is None,
                "pre-dispatch cancellation invented native session",
            )
            check(
                not any(
                    e["action"] == "launch" and e["admission"]["task_id"] == "task-race"
                    for e in events()
                ),
                "cancellation raced into initial launch",
            )
            checks += ["cancel_during_online_observation_zero_launch"]
            contract_receipts.append(
                {
                    "case": "cancellation",
                    "status": "passed",
                    "negative_control": "stale binding rejected",
                    "positive_control": "exact binding accepted and reached observed terminal",
                    "accepted_cancel_effect_count": cancel_effect_count,
                    "pre_dispatch_orphan_launches": sum(
                        e["action"] == "launch"
                        and e["admission"]["task_id"] == "task-race"
                        for e in events()
                    ),
                    "deadline_seconds": 25,
                    "cleanup": "verified_at_lane_teardown",
                    "evidence_class": "real_temporal_with_scoped_synthetic_peer",
                }
            )
            ledger = events()
            launches = [e for e in ledger if e["action"] == "launch"]
            check(
                len(launches) == 2
                and [e["admission"]["host_id"] for e in launches] == [a["host_id"]] * 2,
                "alternate-host or duplicate dispatch",
            )
            first_actions = [
                e["action"] for e in ledger if e["admission"]["revision"] == 1
            ]
            check(
                first_actions.index("launch")
                < first_actions.index("discover")
                < first_actions.index("cancel"),
                "reconciliation call order",
            )
            replay_expected = {
                workflow_id: client({"command": "operation", "job_id": workflow_id})
                for workflow_id in (job, job2, race_job)
            }
            check(
                replay_expected[job]["state"] == "observed_completed"
                and replay_expected[job2]["state"] == "observed_completed"
                and replay_expected[race_job]["state"] == "observed_cancelled",
                "pre-replay terminal outcomes differ from expected",
            )
            check(
                replay_expected[job2] == job2_terminal
                and replay_expected[race_job] == stopped,
                "pre-replay readback changed an observed operation outcome",
            )
            registry_before_replay = client(
                {"command": "registry", "registry_id": "registry-v1"}
            )
            expected_admissions = {job: a, job2: revision, race_job: race}
            replayed_bindings = {}
            for workflow_id in [job, job2, race_job, "registry-v1"]:
                history = client({"command": "history", "workflow_id": workflow_id})
                if workflow_id in expected_admissions:
                    expected = expected_admissions[workflow_id]
                    scheduled_calls = []
                    for event in history["events"]:
                        attrs = event.get("attributes") or {}
                        if "ActivityTaskScheduledEventAttributes" not in attrs:
                            continue
                        payload = attrs["ActivityTaskScheduledEventAttributes"][
                            "input"
                        ]["payloads"][0]["data"]
                        scheduled_calls.append(json.loads(base64.b64decode(payload)))
                    check(
                        scheduled_calls,
                        f"history has no effect-port calls for {workflow_id}",
                    )
                    replayed_bindings[workflow_id] = observed_history_binding(
                        expected, scheduled_calls
                    )
                if workflow_id == race_job:
                    scheduled = {}
                    completed_online = []
                    cancel_updates = []
                    # SDK1.2 exports History through its Rust Serde representation:
                    # snake_case event fields and an externally tagged attributes enum.
                    for event in history["events"]:
                        attrs = event.get("attributes") or {}
                        if "ActivityTaskScheduledEventAttributes" in attrs:
                            scheduled_attrs = attrs[
                                "ActivityTaskScheduledEventAttributes"
                            ]
                            value = json.loads(
                                base64.b64decode(
                                    scheduled_attrs["input"]["payloads"][0]["data"]
                                )
                            )
                            scheduled[str(event["event_id"])] = value
                        if "WorkflowExecutionUpdateAcceptedEventAttributes" in attrs:
                            cancel_updates.append(int(event["event_id"]))
                        if "ActivityTaskCompletedEventAttributes" in attrs:
                            completed_attrs = attrs[
                                "ActivityTaskCompletedEventAttributes"
                            ]
                            original = scheduled[
                                str(completed_attrs["scheduled_event_id"])
                            ]
                            value = json.loads(
                                base64.b64decode(
                                    completed_attrs["result"]["payloads"][0]["data"]
                                )
                            )
                            if (
                                original["action"] == "observe_host"
                                and value["status"] == "online"
                            ):
                                completed_online.append(int(event["event_id"]))
                    check(
                        len(cancel_updates) == 1
                        and len(completed_online) == 1
                        and cancel_updates[0] < completed_online[0],
                        f"Temporal history did not record held Online reply completion after cancel acceptance: updates={cancel_updates}, online={completed_online}",
                    )
                    race_history_order = {
                        "cancel_update_accepted_event": cancel_updates[0],
                        "online_activity_completed_event": completed_online[0],
                    }
                    checks += ["history_records_online_reply_after_cancel_acceptance"]
                path = directory / f"history-{workflow_id}.json"
                path.write_text(json.dumps(history))
                result = lane.run_client(
                    image,
                    ["replay", f"/effects/{path.name}"],
                    mounts=mounts,
                    deadline=40,
                )
                check(
                    json.loads(result.stdout)["status"] == "passed",
                    "real history replay failed",
                )
            replay_actual = {
                workflow_id: client({"command": "operation", "job_id": workflow_id})
                for workflow_id in (job, job2, race_job)
            }
            check(
                replay_actual == replay_expected,
                "replay changed terminal outcomes or execution bindings",
            )
            check(
                client({"command": "registry", "registry_id": "registry-v1"})
                == registry_before_replay,
                "registry outcome changed after replay",
            )
            check(events() == ledger, "history replay invoked activity ports")
            checks += [
                "real_history_replay_registry_and_operations",
                "independent_launch_and_cancel_counts_and_order",
                "replay_preserves_terminal_outcomes_and_bindings",
                "history_activity_inputs_preserve_complete_execution_identity",
            ]
            contract_receipts.append(
                {
                    "case": "replay",
                    "status": "passed",
                    "positive_control": "all retained histories replayed and post-replay workflow snapshots matched pre-replay outcomes",
                    "negative_control": "independent peer ledger unchanged by replay",
                    "peer_event_count_before_replay": len(ledger),
                    "peer_event_count_after_replay": len(events()),
                    "expected_and_observed_outcomes": {
                        k: v["state"] for k, v in replay_expected.items()
                    },
                    "deadline_seconds": 40,
                    "cleanup": "verified_at_lane_teardown",
                    "evidence_class": "real_temporal_with_scoped_synthetic_peer",
                }
            )
            contract_receipts.append(
                {
                    "case": "identity",
                    "status": "passed",
                    "positive_control": "native session and full binding survived worker recovery, history inputs, and replay readbacks",
                    "negative_control": "conflicting host binding rejected",
                    "binding": snap["binding"],
                    "history_bindings": {
                        k: {
                            field: v[field]
                            for field in (
                                "task_id",
                                "revision",
                                "operation_id",
                                "policy_revision",
                                "host_id",
                                "workspace_id",
                                "lease_epoch",
                            )
                        }
                        for k, v in replayed_bindings.items()
                    },
                    "post_replay_snapshots_equal": True,
                    "deadline_seconds": 40,
                    "cleanup": "verified_at_lane_teardown",
                    "evidence_class": "real_temporal_with_scoped_synthetic_peer",
                }
            )
        # Lane cleanup is checked after worker failure and successful replay alike.
        if local_observer is None:
            for kind, name in (
                ("container", lane.server),
                ("container", worker),
                ("container", worker2),
                ("network", lane.network),
                ("volume", lane.volume),
            ):
                result = subprocess.run(
                    ["docker", kind, "inspect", name],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                check(
                    confirmed_absent(kind, name, result), f"unverified {kind} cleanup"
                )
        report: dict[str, Any] = {
            "status": "passed",
            "evidence_class": "isolated_integration",
            "checks": checks,
            "image_id": image,
            "sdk_revision": manifest["sdk_revision"],
            "source_hashes": manifest["source_hashes"],
            "launch_count": 2,
            "cancel_count": 1,
            "race_observations": {
                "before_release": held,
                "online_reply_after_release": online_reply,
                "temporal_history_order": race_history_order,
            },
            "cleanup": "passed",
            "live_acceptance": "not_run",
            "boundary_matrix": {
                "core": "real",
                "temporal": "real_dev_database",
                "host": "scripted_activity_peer",
                "browser": "not_exercised",
                "delivery": "not_exercised",
                "provider": "not_exercised",
            },
        }
        platform_root = pathlib.Path(platform).resolve()
        report["core_temporal_contracts"] = {
            "status": "passed",
            "evidence_class": "isolated_integration",
            "core_base_commit": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
            ).strip(),
            "core_working_file_sha256": {
                name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
                for name in (
                    "tools/test_temporal_runtime.py",
                    "tools/runtime_artifact.py",
                    "tools/prepare_temporal_runtime.py",
                    "specs/runtime.md",
                )
            },
            "platform_commit": subprocess.check_output(
                ["git", "-C", str(platform_root), "rev-parse", "HEAD"], text=True
            ).strip(),
            "platform_lane_sha256": hashlib.sha256(
                (platform_root / "tools/temporal_lane.py").read_bytes()
            ).hexdigest(),
            "platform_prepared_manifest_sha256": hashlib.sha256(
                (pathlib.Path(platform_prepared) / "prepared.json").read_bytes()
            ).hexdigest(),
            "candidate_manifest_sha256": hashlib.sha256(
                (pathlib.Path(core_prepared) / "manifest.json").read_bytes()
            ).hexdigest(),
            "image_id": image,
            "builder_image_id": manifest["builder_image_id"],
            "sdk_revision": manifest["sdk_revision"],
            "builder_archive": archive_receipt,
            "cases": contract_receipts,
            "live_acceptance": "not_run",
            "boundary_matrix": {
                "core": "real",
                "temporal": "real_dev_database",
                "peer": "scoped_synthetic",
            },
        }
        return report


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--platform", required=True)
    p.add_argument("--platform-prepared", required=True)
    p.add_argument("--core-prepared", default=str(ROOT / "local/runtime-prepared"))
    p.add_argument(
        "--candidate-manifest",
        help="explicit local candidate manifest; still validates current source, labels and executable bytes",
    )
    p.add_argument(
        "--builder-archive",
        required=True,
        help="exact local builder archive whose bytes and config must match temporal/toolchain.json",
    )
    p.add_argument("--report", default=str(ROOT / "local/runtime-tests.json"))
    p.add_argument(
        "--local-no-rebuild",
        action="store_true",
        help="local-only; reuse one exact prepared amd64 Temporal image ID without build/pull/load",
    )
    p.add_argument(
        "--local-event-receipt",
        type=pathlib.Path,
        help="new exclusive credential-free Docker lifecycle receipt for local no-rebuild mode",
    )
    p.add_argument(
        "--prior-local-receipt",
        type=pathlib.Path,
        help="exact prior offline receipt that binds the prepared Platform image to its source",
    )
    p.add_argument(
        "--deadline-monotonic",
        type=float,
        help="absolute parent-owned monotonic deadline shared with the candidate supervisor",
    )
    p.add_argument(
        "--local-run-id", help="parent-issued run identifier for custody labels"
    )
    a = p.parse_args()
    observer = None
    if a.local_no_rebuild:
        if (
            os.environ.get("CI", "").lower() == "true"
            or os.environ.get("GITHUB_ACTIONS", "").lower() == "true"
        ):
            raise SystemExit("local no-rebuild mode is disabled in CI")
        if os.environ.get("RUNSPINDLE_TEMPORAL_RETAIN", "0") != "0":
            raise SystemExit(
                "local no-rebuild mode requires diagnostics retention to remain disabled"
            )
        if a.local_event_receipt is None or a.prior_local_receipt is None:
            raise SystemExit(
                "local no-rebuild mode requires an explicit event receipt and prior local receipt"
            )
        try:
            if a.deadline_monotonic is None or a.local_run_id is None:
                raise LocalNoRebuildError(
                    "local mode requires the parent deadline and run identity"
                )
            observer = LocalDockerObserver(
                a.local_event_receipt,
                deadline_monotonic=a.deadline_monotonic,
                run_id=a.local_run_id,
            )
            core_head = verify_core_candidate_parent(ROOT, runner=observer.runner)
            preflight = verify_temporal_inputs(
                pathlib.Path(a.platform),
                pathlib.Path(a.platform_prepared),
                a.prior_local_receipt,
                runner=observer.runner,
            )
            observer._write(
                {
                    "type": "preflight",
                    "core_head": core_head,
                    "platform_commit": preflight["platform_commit"],
                    "pins_sha256": preflight["platform_pins_sha256"],
                    "prepared_sha256": preflight["platform_prepared_sha256"],
                    "daemon_id": preflight["daemon"]["daemon_id"],
                    "image_id": preflight["platform_image"]["image_id"],
                    "architecture": preflight["platform_image"]["architecture"],
                    "status": "passed_policy_qualification_not_claimed",
                }
            )
        except BaseException as exc:
            if observer is not None:
                observer._write(
                    {
                        "type": "preflight_failure",
                        "status": "failed_before_runtime",
                        "error_type": type(exc).__name__,
                    }
                )
                observer.close_receipt()
            raise
    try:
        report = test(
            a.platform,
            a.platform_prepared,
            a.core_prepared,
            a.candidate_manifest,
            a.builder_archive,
            observer,
        )
        if observer is not None:
            events = [
                json.loads(line)
                for line in a.local_event_receipt.read_text().splitlines()
            ]
            cleanup = validate_no_rebuild_events(events)
            report["local_no_rebuild"] = {
                "status": "passed",
                "policy_qualification": "not_claimed; Platform remains linux/arm64-only",
                "live_acceptance": "not_run",
                "event_receipt": str(a.local_event_receipt),
                "events": events,
                "independent_cleanup": cleanup,
            }
    except BaseException as exc:
        if observer is not None:
            observer._write(
                {
                    "type": "fixture_failure",
                    "status": "failed",
                    "error_type": type(exc).__name__,
                }
            )
        raise
    finally:
        if observer is not None:
            observer.close_receipt()
    pathlib.Path(a.report).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))
