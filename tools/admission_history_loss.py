"""Observer for a discarded, fixture-owned Temporal volume and surviving Host data."""

from __future__ import annotations

import base64
import copy
import hashlib
import json
import os
import re
import sqlite3
import uuid
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from subprocess import CompletedProcess
from typing import Any

from tools.test_host_runtime import require

Json = dict[str, Any]
Ledger = tuple[
    list[tuple[int, str, str]], list[tuple[str, str]], list[tuple[int, int, int, bytes]]
]


def client(lane: Any, image: str, directory: Path, command: Json) -> Any:
    name = "command-" + uuid.uuid4().hex + ".json"
    (directory / name).write_text(json.dumps(command))
    result = lane.run_client(
        image,
        ["client", "http://temporal:7233", "/effects/" + name],
        mounts=mount(directory),
        deadline=45,
    )
    return json.loads(result.stdout)


def mount(directory: Path) -> list[Json]:
    return [{"source": str(directory), "target": "/effects", "read_only": False}]


def variants(request: Json) -> Iterator[tuple[str, Json]]:
    for name in ("original", "operation_and_digest", "digest_only"):
        variant = copy.deepcopy(request)
        if name != "original":
            variant["admission"]["normalized_digest"] = hashlib.sha256(
                b"changed digest"
            ).hexdigest()
        if name == "operation_and_digest":
            variant["admission"]["operation_id"] += "-replacement"
        yield name, variant


def read_db(directory: Path, name: str) -> closing[sqlite3.Connection]:
    return closing(sqlite3.connect((directory / name).as_uri() + "?mode=ro", uri=True))


def ledger(directory: Path) -> Ledger:
    with read_db(directory, "native-peer.sqlite") as db:
        db.execute("BEGIN")
        calls = db.execute("SELECT id,action,binding FROM calls ORDER BY id").fetchall()
        sessions = db.execute(
            "SELECT operation,observation FROM sessions ORDER BY operation"
        ).fetchall()
    with read_db(directory, "host.sqlite") as db:
        host = db.execute(
            "SELECT id,version,generation,state FROM host_state ORDER BY id"
        ).fetchall()
    return calls, sessions, host


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def original_observations(rows: Ledger, expected_requests: tuple[Json, Json]) -> None:
    calls, sessions, host = rows
    launches = [json.loads(b) for _, action, b in calls if action == "launch"]
    require(
        len(launches) == len(sessions) == len(expected_requests),
        "original effects missing",
    )
    require(len(host) == 1, "original Host store missing")
    stored = json.loads(host[0][3])["entries"]
    for launch, request in zip(launches, expected_requests):
        a = request["admission"]
        binding_fields = (
            "task_id",
            "revision",
            "operation_id",
            "policy_revision",
            "host_id",
            "workspace_id",
            "lease_epoch",
        )
        operation = a["operation_id"]
        observed = json.loads(dict(sessions)[operation])
        require(
            launch == {k: a[k] for k in binding_fields}
            and observed["binding"] == launch,
            "source launch/session binding differs",
        )
        require(
            observed["terminal"] == "Completed" and observed["native_session_id"],
            "source peer terminal missing",
        )
        entry = stored[operation]
        require(
            entry["binding"] == launch
            and entry["execution"] == {"Terminal": "Completed"}
            and entry["native_session_id"] == observed["native_session_id"],
            "source Host/peer terminal mismatch",
        )


def unchanged(expected: Ledger, directory: Path) -> Ledger:
    after = ledger(directory)
    require(
        after == expected,
        "Host state or independent peer calls/sessions changed",
    )
    return after


def copy_stores(source: Path, destination: Path) -> None:
    for name in ("host.sqlite", "native-peer.sqlite"):
        with (
            read_db(source, name) as old,
            closing(sqlite3.connect(destination / name)) as new,
        ):
            old.backup(new)


def attributes(history: Json, name: str) -> list[Json]:
    return [
        e["attributes"][name]
        for e in history["events"]
        if name in (e.get("attributes") or {})
    ]


def update_poll(
    lane: Any, registry: str, run: str, update: str, check: bool = True
) -> CompletedProcess[str]:
    result: CompletedProcess[str] = lane.cli(
        "workflow",
        "update",
        "result",
        "--workflow-id",
        registry,
        "--run-id",
        run,
        "--update-id",
        update,
        "--output",
        "none",
        "--command-timeout",
        "8s",
        check=check,
    )
    return result


STATUS_FIELD = re.compile(
    r"""\b(?:grpc[-_ ]status(?:[-_ ]code)?|(?:status\s+)?code)\s*[:=]\s*(?:'([^']*)'|"([^"]*)"|([a-zA-Z0-9_]+))""",
    re.I,
)
NOT_FOUND = {"5", "notfound", "some requested entity was not found"}


def workflow_missing(message: str, *, require_code: bool = True) -> bool:
    codes = [
        next(value for value in match.groups() if value is not None).casefold()
        for match in STATUS_FIELD.finditer(message)
    ]
    if (require_code and not codes) or any(code not in NOT_FOUND for code in codes):
        return False
    if re.search(
        r"\b(?:unavailable|deadline ?exceeded|timed? ?out|permission ?denied|namespace not found|"
        r"internal(?: error)?|cancell?ed|unauthenticated|invalid ?argument|failed ?precondition|"
        r"resource ?exhausted|unknown|unimplemented|data ?loss|aborted|already ?exists|out ?of ?range)\b",
        message,
        re.I,
    ):
        return False
    return bool(
        re.search(
            r"\bworkflow (?:executionsRow not found\b|execution not found\b|"
            r"execution with RunId [0-9a-f-]{36} not found\b)",
            message,
            re.I,
        )
    )


def cli_missing(result: CompletedProcess[str]) -> str:
    require(
        result.returncode == 1 and workflow_missing(result.stderr),
        "expected explicit workflow NotFound from Temporal CLI: "
        + result.stderr.strip(),
    )
    return result.stderr.strip()


def core_missing(run_command: Callable[[], Any]) -> str:
    try:
        run_command()
    except RuntimeError as exc:
        error = str(exc)
        require(
            error.startswith("client failed with exit 1:") and workflow_missing(error),
            "expected missing workflow execution from Core: " + error,
        )
        return error
    raise AssertionError("original locator unexpectedly succeeded")


def inspect_missing(lane: Any, runs: dict[str, str]) -> Json:
    results = {}
    for workflow, run in runs.items():
        results[workflow] = {
            method: cli_missing(
                lane.cli(
                    "workflow",
                    method,
                    "--workflow-id",
                    workflow,
                    "--run-id",
                    run,
                    "--output",
                    "json",
                    "--command-timeout",
                    "8s",
                    check=False,
                )
            )
            for method in ("describe", "show")
        }
    return results


def prepared_identity(lane: Any, pins: Json) -> Json:
    return {
        "image_id": lane.image,
        "architecture": lane.metadata["architecture"],
        "cli_binary_sha256": lane.metadata["binary_sha256"],
        "pins_sha256": lane.metadata["pins_sha256"],
        "archive_sha256": pins["cli"]["artifacts"][lane.metadata["architecture"]][
            "sha256"
        ],
        "cli_revision": pins["cli"]["revision"],
    }


def run_identity(
    root: Path, platform: Path, manifest: Json, lane: Any, pins: Json
) -> Json:
    from tools.hygiene import source_fingerprint
    from tools.partition_validation import guest_identity, manifests
    from tools.qualify_verified_authority import require_clean_sources

    revisions = require_clean_sources({"core": root, "platform": platform})
    require(
        revisions["platform"] == "96eb567ef32c68c52c19ea8fd77f11e5340e291b",
        "unreviewed Platform revision",
    )
    runner: Json = {"kind": "local_unattested"}
    if (
        os.environ.get("GITHUB_ACTIONS") == "true"
        or Path("/etc/runspindle-instance.json").exists()
        or Path("/etc/runspindle-image.json").exists()
    ):
        profile = manifests()[0]["image"]
        guest_identity(
            profile
        )  # Verifies instance/image records and pinned closures on this guest.
        runner = {
            "kind": "qualified_strix_guest",
            "image": {
                k: profile[k]
                for k in (
                    "sha256",
                    "source_sha",
                    "controller_sha256",
                    "recipe_sha256",
                    "tool_closure_sha256",
                    "rust_closure_sha256",
                    "builder_archive_sha256",
                    "quality_closure_sha256",
                )
            },
        }
    if os.environ.get("GITHUB_ACTIONS") == "true":
        require(
            os.environ.get("GITHUB_SHA") == revisions["core"]
            and os.environ.get("GITHUB_REPOSITORY") == "newdarwindev/runspindle-core",
            "GitHub checkout does not match this Core revision",
        )
        for key in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"):
            value = os.environ.get(key, "")
            require(re.fullmatch(r"[1-9][0-9]*", value), "invalid GitHub run identity")
            runner[key.lower()] = value
    require(
        manifest["source_sha256"]
        == hashlib.sha256(
            json.dumps(manifest["source_hashes"], sort_keys=True).encode()
        ).hexdigest()
        and manifest["cargo_lock_sha256"] == manifest["source_hashes"]["Cargo.lock"],
        "prepared summary differs from validated source hashes",
    )
    return {
        "revisions": revisions,
        "core_source_fingerprint": source_fingerprint(root),
        "core": {
            key: manifest[key]
            for key in (
                "image_id",
                "binary_sha256",
                "features",
                "dependency_inventory_sha256",
                "source_sha256",
                "cargo_lock_sha256",
            )
        },
        "core_build_record_sha256": hashlib.sha256(
            (root / "docs/runtime-build.json").read_bytes()
        ).hexdigest(),
        "platform": prepared_identity(lane, pins),
        "runner": runner,
    }


def update_reply(event: Json) -> Json:
    payloads = event["outcome"]["value"]["Success"]["payloads"]
    require(len(payloads) == 1, "expected one update result")
    value: Json = json.loads(base64.b64decode(payloads[0]["data"], validate=True))
    return value


def observe_original(
    lane: Any, locator: Json, histories: dict[str, Json]
) -> tuple[dict[str, str], str]:
    history = histories[locator["registry_id"]]
    children = [
        e["workflow_execution"]
        for e in attributes(history, "ChildWorkflowExecutionStartedEventAttributes")
    ]
    require(
        len(children) == 2
        and {c["workflowId"] for c in children}
        == set(histories) - {locator["registry_id"]},
        "child history does not match starts",
    )
    runs = {c["workflowId"]: c["runId"] for c in children}
    runs[locator["registry_id"]] = locator["run_id"]
    for workflow, run in runs.items():
        started = attributes(
            histories[workflow], "WorkflowExecutionStartedEventAttributes"
        )
        require(
            len(started) == 1 and started[0]["original_execution_run_id"] == run,
            "archived history does not belong to the original execution",
        )
        require(
            str(uuid.UUID(run)) == run and uuid.UUID(run).int != 0,
            "invalid original run ID",
        )
        lane.cli(
            "workflow",
            "describe",
            "--workflow-id",
            workflow,
            "--run-id",
            run,
            "--output",
            "none",
        )
        original = lane.cli(
            "workflow",
            "show",
            "--workflow-id",
            workflow,
            "--run-id",
            run,
            "--output",
            "json",
        )
        events = json.loads(original.stdout)["events"]
        require(
            events[0]["workflowExecutionStartedEventAttributes"][
                "originalExecutionRunId"
            ]
            == run,
            "CLI history did not identify the retained execution",
        )
    duplicate_updates = [
        event["meta"]["update_id"]
        for event in attributes(
            history, "WorkflowExecutionUpdateCompletedEventAttributes"
        )
        if update_reply(event).get("status") == "duplicate_delivery"
    ]
    require(bool(duplicate_updates), "retained duplicate outcome missing")
    update = duplicate_updates[0]
    update_poll(lane, locator["registry_id"], locator["run_id"], update)
    return runs, update


def replacement_cases(
    make_lane: Callable[[], Any],
    image: str,
    source: Path,
    script: Json,
    request: Json,
    revision: Json,
    registry: str,
    original_volume: str,
    runs: dict[str, str],
    update: str,
    histories: dict[str, Json],
) -> Json:
    baseline = ledger(source)
    original_observations(baseline, (request, revision))
    require(
        script["authorized"] is True
        and script["authority_valid_until_ms"] is None
        and script["crash_after_prepare"] is False
        and script["online"] is True,
        "fixture authorization or worker changed",
    )
    used_volumes = {original_volume}
    cases: dict[str, Json] = {}
    old = {"registry_id": registry, "run_id": runs[registry]}
    empty: Json = {
        "deliveries": {},
        "revisions": {},
        "terminal": {},
        "pending": [],
        "active": None,
    }
    for name, attempted in variants(request):
        directory = source / ("case-" + name)
        directory.mkdir()
        copy_stores(source, directory)
        (directory / "native-script.json").write_text(
            json.dumps(dict(script, request=attempted))
        )
        unchanged(baseline, directory)
        with make_lane() as lane:
            require(lane.volume not in used_volumes, "test reused a history volume")
            used_volumes.add(lane.volume)
            missing = inspect_missing(lane, runs)

            def command(command: Json) -> Any:
                return client(lane, image, directory, command)

            query = {"command": "host_registry", **old}
            admit = {"command": "admit_host", **old, "request": attempted}
            # These clients cannot start a workflow, and run before the explicit fixture bootstrap.
            before = [core_missing(lambda: command(q)) for q in (query, admit)]
            prior_poll = cli_missing(
                update_poll(lane, registry, runs[registry], update, check=False)
            )
            worker_id = lane.spawn_client(
                image,
                ["worker", "http://temporal:7233", "/effects"],
                mounts=mount(directory),
            )
            replacement = command({"command": "start_host", "registry_id": registry})[
                "run_id"
            ]
            require(replacement != runs[registry], "replacement reused original run")
            current_query = dict(query, run_id=replacement)
            require(
                command(current_query) == empty, "replacement registry was populated"
            )
            after_bootstrap = inspect_missing(lane, runs)
            after = [core_missing(lambda: command(q)) for q in (query, admit)]
            require(
                command(current_query) == empty, "stale submission changed replacement"
            )
            history_command = {"command": "history", "workflow_id": registry}
            fresh = command(history_command)
            require(
                not attributes(fresh, "WorkflowExecutionUpdateAcceptedEventAttributes"),
                "stale admission reached replacement history",
            )
            # Use the original update ID on the replacement with an invalid wire version.
            # A poll by workflow ID alone now has a real, completed update it could return.
            invalid = dict(attempted, version="invalid")
            lane.cli(
                "workflow",
                "update",
                "execute",
                "--workflow-id",
                registry,
                "--run-id",
                replacement,
                "--name",
                "admit",
                "--update-id",
                update,
                "--input",
                json.dumps(invalid),
                "--command-timeout",
                "15s",
                "--output",
                "none",
            )
            update_poll(lane, registry, replacement, update)
            rejected_poll = cli_missing(
                update_poll(lane, registry, runs[registry], update, check=False)
            )
            require(command(current_query) == empty, "replacement gained a reservation")
            fresh = command(history_command)
            marker = attributes(fresh, "WorkflowExecutionUpdateAcceptedEventAttributes")
            completed = attributes(
                fresh, "WorkflowExecutionUpdateCompletedEventAttributes"
            )
            require(
                [e["protocol_instance_id"] for e in marker] == [update]
                and len(completed) == 1
                and completed[0]["meta"]["update_id"] == update
                and update_reply(completed[0]) == {"status": "denied", "job_id": None},
                "missing or additional replacement update or unexpected outcome",
            )
            for attr in (
                "ActivityTaskScheduled",
                "StartChildWorkflowExecutionInitiated",
                "TimerStarted",
            ):
                require(
                    not attributes(fresh, attr + "EventAttributes"),
                    "replacement scheduled work: " + attr,
                )
            unchanged(baseline, directory)
            cases[name] = {
                "replacement_run": replacement,
                "volume": lane.volume,
                "before_bootstrap_executions": missing,
                "after_bootstrap_executions": after_bootstrap,
                "query_update_before_bootstrap": before,
                "query_update_after_bootstrap": after,
                "original_poll_before_bootstrap": prior_poll,
                "original_poll_after_bootstrap": rejected_poll,
                "replacement_marker_outcome": update_reply(completed[0]),
                "replacement_worker": worker_id,
                "replacement_history_sha256": digest(fresh),
                "submitted": attempted,
            }
        # All replacement workers are gone. Include late committed effects in the observation.
        settled_calls, settled_sessions, settled_host = unchanged(baseline, directory)
        cases[name]["after_teardown"] = {
            "peer_calls_sha256": digest(settled_calls),
            "peer_sessions_sha256": digest(settled_sessions),
            "host_generation": settled_host[0][2],
            "host_state_sha256": hashlib.sha256(settled_host[0][3]).hexdigest(),
        }
    unchanged(baseline, source)
    calls, sessions, host = baseline
    return {
        "original_volume": original_volume,
        "original_runs": runs,
        "original_update": update,
        "original_request": request,
        "original_histories": histories,
        "original_history_sha256": {w: digest(h) for w, h in histories.items()},
        "original_peer_calls": calls,
        "original_peer_sessions": sessions,
        "original_host_generation": host[0][2],
        "original_host_state_sha256": hashlib.sha256(host[0][3]).hexdigest(),
        "cases": cases,
    }
