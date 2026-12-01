#!/usr/bin/env python3
"""Authenticated host admission through real Temporal; scripted trust/native peer.

No native wire or Tether claim. An independent SQLite peer ledger counts effects.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import types
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import admission_history_loss as loss  # noqa: E402
from tools.history_loss_build import HistoryBuild  # noqa: E402
from tools.hygiene import digest as file_digest  # noqa: E402
from tools.runtime_artifact import validate  # noqa: E402
from tools.test_host_runtime import admission, require, wait  # noqa: E402


def run(
    platform: str,
    platform_prepared: str,
    core_prepared: str,
    seed: int = 17,
    loss_receipts: list[dict[str, Any]] | None = None,
    history_record: HistoryBuild | None = None,
) -> dict[str, Any]:
    if loss_receipts is None:
        if history_record is not None:
            raise ValueError(
                "reviewed history-loss record supplied without the history-loss test"
            )
        manifest = validate(ROOT, core_prepared)
        require(
            manifest.get("features") == "delivery-runtime", "complete runtime required"
        )
    else:
        history_record = history_record or HistoryBuild.read(ROOT)
        history_record.require_current(ROOT)
    path = Path(platform) / "tools/temporal_lane.py"
    lane_bytes = path.read_bytes()
    if history_record is not None:
        # Platform 96eb567 owns all server, volume and network lifecycle in this test.
        pins = Path(platform) / "temporal/dependencies.json"
        require(
            hashlib.sha256(lane_bytes).hexdigest()
            == "dec0202067f292950b31b03f519b70df91e625c954c99c46d401f32b0900fdb9"
            and hashlib.sha256(pins.read_bytes()).hexdigest()
            == "8318dcd9ecd49755203d45caf3b8b444b01b0f8358fc292be9a61ecb8519772e",
            "unexpected Platform lane or Temporal dependency pin",
        )
    module = types.ModuleType("admission_lane")
    module.__file__ = str(path)
    exec(compile(lane_bytes, str(path), "exec"), module.__dict__)
    with tempfile.TemporaryDirectory(prefix="admission-recovery-") as temporary:
        directory = Path(temporary) / "effects"
        directory.mkdir()
        mounts = loss.mount(directory)
        if history_record is not None:
            observer_mount, observer_identity = loss.verified_observer(
                ROOT, Path(core_prepared), Path(temporary), history_record
            )
            mounts.append(observer_mount)
            manifest = validate(ROOT, core_prepared, history_record=history_record)
        request: dict[str, Any] = {
            "version": "runspindle.integration.v1",
            "admission": admission(seed),
        }
        script: dict[str, Any] = {
            "request": request,
            "authorized": True,
            "online": False,
            "native_session_id": "independently-observed-session",
            "crash_after_launch": False,
            "lost_reply": False,
            "terminal": None,
            "crash_after_prepare": True,
        }

        def write() -> None:
            pending = directory / "native-script.next"
            pending.write_text(json.dumps(script))
            pending.replace(directory / "native-script.json")

        def calls() -> list[tuple[str, Any]]:
            path = directory / "native-peer.sqlite"
            if not path.exists():
                return []
            with closing(
                sqlite3.connect("file:" + str(path) + "?mode=rw", uri=True)
            ) as db:
                db.execute("PRAGMA query_only=ON")
                return [
                    (action, json.loads(b))
                    for action, b in db.execute(
                        "SELECT action,binding FROM calls ORDER BY id"
                    )
                ]

        write()
        with module.Lane(platform_prepared) as lane:

            def client(command: dict[str, Any]) -> Any:
                return loss.client(lane, manifest["image_id"], directory, command)

            def worker() -> str:
                worker_id: str = lane.spawn_client(
                    manifest["image_id"],
                    ["worker", "http://temporal:7233", "/effects"],
                    mounts=mounts,
                )
                return worker_id

            if history_record is not None:
                identity = loss.run_identity(
                    ROOT,
                    Path(platform),
                    manifest,
                    lane,
                    module.read_pins(),
                    history_record,
                )
            registry = "admission-registry"
            w = worker()
            start_registry = {"command": "start_host", "registry_id": registry}
            registry_run = client(start_registry)["run_id"]
            locator = {"registry_id": registry, "run_id": registry_run}

            def admit(r: dict[str, Any] = request) -> Any:
                return client({"command": "admit_host", **locator, "request": r})

            script["authorized"] = False
            write()
            require(
                admit()["status"] == "denied", "actor/grant reference granted authority"
            )
            script["authorized"] = True
            script["authority_valid_until_ms"] = 0
            write()
            require(admit()["status"] == "denied", "expired authority admitted")
            require(not calls(), "denied admission called native peer")
            script["authority_valid_until_ms"] = None
            write()
            with ThreadPoolExecutor(max_workers=4) as pool:
                futures = [pool.submit(admit) for _ in range(4)]
                crashed = w
                exit_code = wait(
                    lambda: json.loads(
                        subprocess.check_output(
                            ["docker", "inspect", crashed], text=True
                        )
                    )[0]["State"],
                    lambda s: not s["Running"],
                )["ExitCode"]
                require(
                    exit_code == 94,
                    "did not interrupt after host prepare commit before child activity reply",
                )
                require(not calls(), "prepare launched native peer")
                # Some concurrent verifier replies can still be pending when the
                # worker stops. Recover them before asserting their outcomes.
                script["crash_after_prepare"] = False
                write()
                w = worker()
                replies = [future.result(timeout=45) for future in futures]
            require(
                sorted(r["status"] for r in replies)
                == ["admitted"] + ["duplicate_delivery"] * 3,
                "concurrent admission duplicated",
            )
            job = (
                "job-"
                + hashlib.sha256(
                    (request["admission"]["task_id"] + "\n1").encode()
                ).hexdigest()
            )
            require({r["job_id"] for r in replies} == {job}, "task identity changed")
            # Drop the admission reply as a caller could; reconstruct server and worker.
            script["crash_after_prepare"] = False
            script["authority_valid_until_ms"] = 0
            write()
            subprocess.run(
                ["docker", "kill", w], check=True, capture_output=True, timeout=20
            )
            lane.restart(abrupt=True)
            w = worker()
            require(
                admit()["status"] == "denied",
                "recovery restored expired admission authority",
            )
            require(not calls(), "expired recovered authority dispatched")
            script["authority_valid_until_ms"] = None
            write()
            require(
                admit() == {"status": "duplicate_delivery", "job_id": job},
                "lost admission reply created another job",
            )

            def query() -> Any:
                return client({"command": "native", "job_id": job})

            wait(query, lambda s: s and s["execution"] == "Queued")
            # Distinguish repeated intent, conflicting delivery and explicit revision.
            another = copy.deepcopy(request)
            another["admission"]["delivery_id"] = "same-intent-new-delivery"
            script["request"] = another
            write()
            same = admit(another)
            require(
                same["job_id"] == job and same["status"] == "existing_revision",
                "new delivery duplicated semantic intent",
            )
            conflict = copy.deepcopy(request)
            conflict["admission"]["host_id"] = "alternate-host"
            script["request"] = conflict
            write()
            require(
                admit(conflict)["status"] == "delivery_conflict",
                "authenticated conflicting replay accepted",
            )
            revision = copy.deepcopy(request)
            revision["admission"].update(
                delivery_id="explicit-revision",
                revision=2,
                predecessor_revision=1,
                operation_id="second-operation",
            )
            script["request"] = revision
            write()
            require(
                admit(revision)["status"] == "predecessor_active",
                "active predecessor bypassed",
            )
            script["request"] = request
            script["online"] = True
            script["terminal"] = "completed"
            write()
            wait(query, lambda s: s and s["execution"] == {"Terminal": "Completed"})
            wait(
                lambda: client({"command": "host_registry", **locator}),
                lambda s: job in s["terminal"],
            )
            script["request"] = revision
            write()
            next_reply = admit(revision)
            require(
                next_reply["status"] == "admitted",
                "explicit successor denied after observed predecessor",
            )
            wait(
                lambda: client({"command": "native", "job_id": next_reply["job_id"]}),
                lambda s: s and s["execution"] == {"Terminal": "Completed"},
            )
            observed = calls()
            launches = [b for action, b in observed if action == "launch"]
            require(
                [b["revision"] for b in launches] == [1, 2],
                "predecessor launch ordering/duplicate violated",
            )
            require(
                all(b["host_id"] == "explicit-host" for b in launches),
                "alternate host dispatch",
            )
            histories = {}
            for workflow in (registry, job, next_reply["job_id"]):
                history = client({"command": "history", "workflow_id": workflow})
                histories[workflow] = history
                history_path = directory / "history.json"
                history_path.write_text(json.dumps(history))
                replay = lane.run_client(
                    manifest["image_id"],
                    ["replay", "/effects/history.json"],
                    mounts=mounts,
                    deadline=45,
                )
                require(
                    json.loads(replay.stdout)["status"] == "passed",
                    "history replay failed",
                )
            require(calls() == observed, "history replay invoked native effect")
            starts = [
                e
                for e in histories[registry]["events"]
                if "ChildWorkflowExecutionStartedEventAttributes"
                in e.get("attributes", {})
            ]
            require(
                len(starts) == 2, "duplicate child workflow after admission recovery"
            )

            if history_record is not None:
                wait(
                    lambda: client({"command": "host_registry", **locator}),
                    lambda s: next_reply["job_id"] in s["terminal"],
                )
                original_volume = lane.volume
                retained = {}
                for case, attempted in loss.variants(request):
                    script["request"] = attempted
                    write()
                    expected = (
                        "duplicate_delivery"
                        if case == "original"
                        else "delivery_conflict"
                    )
                    retained[case] = admit(attempted)
                    require(
                        retained[case]["status"] == expected,
                        "retained history returned an unexpected result for " + case,
                    )
                for workflow in list(histories):
                    histories[workflow] = client(
                        {"command": "history", "workflow_id": workflow}
                    )
                    if workflow != registry:
                        require(
                            "WorkflowExecutionCompletedEventAttributes"
                            in histories[workflow]["events"][-1]["attributes"],
                            "source child history was incomplete",
                        )
                original_runs, update, original_reads = loss.observe_original(
                    lane, w, locator, histories
                )

            # Close the retained run through the isolated server's CLI. A fresh
            # Core client must fail before it can replace the admission state.
            lane.cli(
                "workflow",
                "terminate",
                "--workflow-id",
                registry,
                "--run-id",
                registry_run,
            )
            closed_registry = client({"command": "history", "workflow_id": registry})
            require(
                "WorkflowExecutionTerminatedEventAttributes"
                in closed_registry["events"][-1]["attributes"],
                "expected termination of the original registry run",
            )
            try:
                client(start_registry)
            except RuntimeError as error:
                if "Workflow already started" not in str(error):
                    raise
            else:
                raise AssertionError("closed admission registry was replaced")
            require(
                client({"command": "history", "workflow_id": registry})
                == closed_registry,
                "rejected start changed the retained registry history",
            )
            require(calls() == observed, "rejected start invoked the native peer")
            outcome = {
                "seed": seed,
                "admission_callers": 4,
                "child_workflows": 2,
                "launch_revisions": [b["revision"] for b in launches],
                "authority": "scripted_exact_request_default_deny_expiry",
                "recovery": "fresh_server_worker_after_host_prepare_commit_before_activity_reply",
                "replay": "registry_and_children_no_effects",
                "closed_registry_start": "denied_original_history_and_effects_retained",
                "native_wire": "blocked",
            }
        if history_record is not None and loss_receipts is not None:
            histories[registry] = closed_registry
            receipt = loss.replacement_cases(
                lambda: module.Lane(platform_prepared),
                manifest["image_id"],
                observer_mount,
                identity["platform"]["image_id"],
                directory,
                script,
                request,
                revision,
                registry,
                original_volume,
                original_runs,
                update,
                histories,
            )
            require(
                identity
                == loss.run_identity(
                    ROOT,
                    Path(platform),
                    manifest,
                    lane,
                    module.read_pins(),
                    history_record,
                ),
                "source, build record or runner identity changed during qualification",
            )
            require(
                file_digest(Path(observer_mount["source"]))
                == observer_identity["binary_sha256"],
                "observer changed during qualification",
            )
            identity["observer"] = observer_identity
            receipt["original_typed_reads"] = original_reads
            receipt["identity"] = identity
            receipt["retained_admission_replies"] = retained
            loss_receipts.append(receipt)
            outcome["missing_original_registry"] = (
                "three_first_requests_held_no_peer_effects"
            )
        return outcome


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--platform", required=True)
    parser.add_argument("--platform-prepared", required=True)
    parser.add_argument("--core-prepared", required=True)
    parser.add_argument("--report", required=True)
    parser.add_argument(
        "--history-loss",
        action="store_true",
        help="also discard each fixture-owned Temporal store and test fresh replacements",
    )
    args = parser.parse_args()
    receipts: list[dict[str, Any]] | None = [] if args.history_loss else None
    record = HistoryBuild.read(ROOT) if args.history_loss else None
    results = [
        run(
            args.platform,
            args.platform_prepared,
            args.core_prepared,
            loss_receipts=receipts,
            history_record=record,
        )
        for _ in range(2)
    ]
    require(results[0] == results[1], "normalized seeded outcomes changed")
    report = {
        "status": "passed",
        "evidence_class": "isolated_integration",
        "repeat_runs": 2,
        "normalized_outcome": results[0],
        "live_acceptance": "not_run",
    }
    if record is not None:
        record.require_current(ROOT)
    if receipts is not None:
        report["history_loss_evidence"] = receipts
    Path(args.report).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "history_loss_evidence"}))
