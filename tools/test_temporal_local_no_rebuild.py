from __future__ import annotations

import hashlib
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace
from typing import NoReturn, TypedDict, Unpack
from unittest import mock

from tools.orchestration_candidate import read_event_receipt
from tools.runtime_artifact import validate as validate_runtime_artifact
from tools.temporal_local_no_rebuild import (
    CORE_BASE,
    CORE_IMAGE_ID,
    EXPECTED_CONTEXT,
    EXPECTED_DAEMON_ID,
    PLATFORM_COMMIT,
    PLATFORM_IMAGE_ID,
    PLATFORM_LANE_SHA256,
    PLATFORM_PREPARED_SHA256,
    LocalDockerObserver,
    LocalNoRebuildError,
    confirmed_absent,
    inspect_pinned_image,
    run_after_verified_preflight,
    sha256_bytes,
    validate_cleanup_events,
    validate_no_rebuild_events,
    verify_core_candidate_parent,
    verify_daemon,
    verify_live_container,
    verify_prior_receipt,
)


class _RunOptions(TypedDict):
    capture_output: bool
    text: bool
    timeout: float
    check: bool


def proc(
    argv: list[str], *, returncode: int = 0, stdout: str = "", stderr: str = ""
) -> SimpleNamespace:
    return SimpleNamespace(
        args=argv, returncode=returncode, stdout=stdout, stderr=stderr
    )


def image_document(
    image_id: str = PLATFORM_IMAGE_ID, arch: str = "amd64"
) -> dict[str, str | list[str]]:
    return {"Id": image_id, "Os": "linux", "Architecture": arch, "RepoDigests": []}


class TemporalLocalNoRebuildTests(unittest.TestCase):
    def test_only_exact_missing_resource_diagnostics_prove_teardown(self) -> None:
        for kind, reason in (
            ("container", "Error: No such object: worker"),
            ("container", "Error: No such container: worker"),
            ("container", "Error response from daemon: No such container: worker"),
            ("network", "Error response from daemon: network worker not found"),
            ("volume", "Error response from daemon: get worker: no such volume"),
        ):
            result = subprocess.CompletedProcess([], 1, "[]\n", reason + "\n")
            self.assertTrue(confirmed_absent(kind, "worker", result))
            self.assertFalse(confirmed_absent(kind, "other", result))
        for result in (
            subprocess.CompletedProcess([], 0, "[{}]", ""),
            subprocess.CompletedProcess([], 1, "", "permission denied"),
            subprocess.CompletedProcess(
                [], 1, "", "dial unix: no such file or directory"
            ),
            subprocess.CompletedProcess([], 1, "[{}]", "Error: No such object: worker"),
            subprocess.CompletedProcess([], -9, "", "Error: No such object: worker"),
        ):
            self.assertFalse(confirmed_absent("container", "worker", result))

    def test_mutable_or_off_by_one_reference_is_rejected_before_inspect(self) -> None:
        calls: list[list[str]] = []

        def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
            calls.append(argv)
            return proc(argv, stdout=json.dumps(image_document()))

        with self.assertRaisesRegex(LocalNoRebuildError, "mutable"):
            inspect_pinned_image(
                "runspindle-temporal:latest", PLATFORM_IMAGE_ID, runner=runner
            )
        off_by_one = PLATFORM_IMAGE_ID[:-1] + (
            "0" if PLATFORM_IMAGE_ID[-1] != "0" else "1"
        )
        with self.assertRaisesRegex(LocalNoRebuildError, "differs from the pinned"):
            inspect_pinned_image(off_by_one, PLATFORM_IMAGE_ID, runner=runner)
        self.assertEqual(calls, [])

    def test_confirmed_config_and_architecture_mismatches_fail(self) -> None:
        cases = [
            image_document(CORE_IMAGE_ID),
            image_document(PLATFORM_IMAGE_ID, "arm64"),
            {"Id": PLATFORM_IMAGE_ID, "Os": "linux", "Architecture": "amd64"},
        ]
        for document in cases:
            with self.subTest(document=document):
                calls: list[list[str]] = []

                def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
                    calls.append(argv)
                    return proc(argv, stdout=json.dumps(document))

                with self.assertRaises(LocalNoRebuildError):
                    inspect_pinned_image(
                        PLATFORM_IMAGE_ID, PLATFORM_IMAGE_ID, runner=runner
                    )
                self.assertEqual(len(calls), 1)

    def test_valid_exact_config_receipt_is_sanitized(self) -> None:
        def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
            return proc(argv, stdout=json.dumps(image_document()))

        self.assertEqual(
            inspect_pinned_image(PLATFORM_IMAGE_ID, PLATFORM_IMAGE_ID, runner=runner),
            {
                "image_id": PLATFORM_IMAGE_ID,
                "os": "linux",
                "architecture": "amd64",
                "repo_digests": [],
            },
        )

    def test_prior_receipt_must_bind_exact_platform_and_all_four_cases(self) -> None:
        raw = b"fixture receipt bytes"
        cases = [
            {"case": name, "status": "passed", "cleanup": "verified_at_lane_teardown"}
            for name in ("retry", "cancellation", "replay", "identity")
        ]
        report = {
            "core_commit": "5b5af3636cf490bf51a76e6e6f9109a6ef3c3a68",
            "status": "passed",
            "evidence_class": "offline_candidate",
            "live_acceptance": "not_run",
            "preflight": {
                "platform_commit": PLATFORM_COMMIT,
                "platform_lane_sha256": PLATFORM_LANE_SHA256,
                "platform_prepared_manifest_sha256": PLATFORM_PREPARED_SHA256,
            },
            "harness": {
                "status": "passed",
                "cleanup": "passed",
                "live_acceptance": "not_run",
                "core_temporal_contracts": {
                    "status": "passed",
                    "core_base_commit": "5b5af3636cf490bf51a76e6e6f9109a6ef3c3a68",
                    "platform_commit": PLATFORM_COMMIT,
                    "platform_prepared_manifest_sha256": PLATFORM_PREPARED_SHA256,
                    "cases": cases,
                },
            },
        }
        with mock.patch(
            "tools.temporal_local_no_rebuild.PRIOR_LOCAL_RECEIPT_SHA256",
            sha256_bytes(raw),
        ):
            verify_prior_receipt(report, raw)
            bad = json.loads(json.dumps(report))
            bad["harness"]["core_temporal_contracts"][
                "platform_prepared_manifest_sha256"
            ] = "0" * 64
            with self.assertRaisesRegex(LocalNoRebuildError, "four clean"):
                verify_prior_receipt(bad, raw)
            with self.assertRaisesRegex(LocalNoRebuildError, "digest differs"):
                verify_prior_receipt(report, raw + b"tampered")

    def test_bad_preflight_never_calls_runtime(self) -> None:
        runtime_calls: list[str] = []

        def bad_preflight() -> NoReturn:
            raise LocalNoRebuildError("bad image pin")

        with self.assertRaisesRegex(LocalNoRebuildError, "bad image pin"):
            run_after_verified_preflight(
                bad_preflight, lambda _: runtime_calls.append("run")
            )
        self.assertEqual(runtime_calls, [])

    def test_daemon_or_headroom_mismatch_blocks_runtime_before_image_inspect(
        self,
    ) -> None:
        runtime_calls: list[str] = []
        calls: list[list[str]] = []

        def wrong_daemon(argv: list[str], **kwargs: object) -> SimpleNamespace:
            calls.append(argv)
            if argv[:3] == ["docker", "context", "show"]:
                return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
            return proc(argv, stdout="wrong-daemon|linux|x86_64|/var/lib/docker\n")

        with self.assertRaisesRegex(LocalNoRebuildError, "daemon identity"):
            run_after_verified_preflight(
                lambda: verify_daemon(runner=wrong_daemon),
                lambda _: runtime_calls.append("run"),
            )
        self.assertEqual(runtime_calls, [])
        self.assertEqual(len(calls), 2)

        def expected_daemon(argv: list[str], **kwargs: object) -> SimpleNamespace:
            if argv[:3] == ["docker", "context", "show"]:
                return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
            return proc(
                argv, stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n"
            )

        with self.assertRaisesRegex(LocalNoRebuildError, "30 GiB reserve"):
            run_after_verified_preflight(
                lambda: verify_daemon(
                    runner=expected_daemon,
                    disk_usage=lambda _: SimpleNamespace(free=30 * 1024**3 - 1),
                ),
                lambda _: runtime_calls.append("run"),
            )
        self.assertEqual(runtime_calls, [])

    def test_build_is_rejected_before_runner_and_recorded_as_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            calls: list[list[str]] = []
            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=lambda argv, **kw: calls.append(argv),
            )
            try:
                with self.assertRaisesRegex(LocalNoRebuildError, "forbidden"):
                    observer.docker("build", "--network", "none")
            finally:
                observer.close_receipt()
            self.assertEqual(calls, [])
            events = [
                json.loads(line)
                for line in (pathlib.Path(tmp) / "events.jsonl")
                .read_text()
                .splitlines()
            ]
            self.assertEqual(events[-1]["status"], "rejected_before_execution")

    def test_malformed_event_receipt_is_preserved_as_a_failed_event(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "events.jsonl"
            path.write_text('{"type":"ok"}\nnot-json\n[]\n')
            events = read_event_receipt(path)
            self.assertEqual(events[0], {"type": "ok"})
            self.assertEqual(
                [event["type"] for event in events[1:]],
                ["receipt_parse_error", "receipt_parse_error"],
            )
            with self.assertRaises(LocalNoRebuildError):
                validate_no_rebuild_events(events)

    def test_foreign_temporal_lane_blocks_without_mutating_resources(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            calls: list[list[str]] = []

            def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
                calls.append(argv)
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(
                        argv,
                        stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                    )
                if argv[:3] == ["docker", "ps", "-aq"]:
                    return proc(argv, stdout="foreign-id\n")
                if argv[:3] == ["docker", "inspect", "--format"]:
                    return proc(argv, stdout="runspindle-temporal-root-owned\n")
                raise AssertionError(f"unexpected Docker operation: {argv}")

            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            try:
                with self.assertRaisesRegex(
                    LocalNoRebuildError, "another Temporal lane"
                ):
                    observer.docker("ps")
            finally:
                observer.close_receipt()
            self.assertEqual(len(calls), 4)
            self.assertFalse(
                any(
                    argv[1] in ("rm", "stop", "kill") for argv in calls if len(argv) > 1
                )
            )

    def test_unknown_resource_is_never_removed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            calls: list[list[str]] = []

            def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
                calls.append(argv)
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(
                        argv,
                        stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                    )
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                return proc(
                    argv,
                    returncode=1,
                    stderr="Error: No such object: foreign-container\n",
                )

            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            try:
                with self.assertRaisesRegex(
                    LocalNoRebuildError, "not tracked by this run"
                ):
                    observer.docker("rm", "--force", "foreign-container")
            finally:
                observer.close_receipt()
            self.assertNotIn(["docker", "rm", "--force", "foreign-container"], calls)

    def test_replaced_volume_identity_is_never_removed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            calls: list[list[str]] = []

            def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
                calls.append(argv)
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(
                        argv,
                        stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                    )
                if argv[:3] == ["docker", "volume", "inspect"]:
                    return proc(
                        argv,
                        stdout=json.dumps(
                            [{"Name": "lane-db", "CreatedAt": "2099-01-01T00:00:00Z"}]
                        ),
                    )
                raise AssertionError(f"unexpected Docker operation: {argv}")

            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            observer.expected["volume"].add("lane-db")
            observer.current_ids["volume"]["lane-db"] = "lane-db"
            observer.volume_created_at["lane-db"] = "2026-12-09T00:00:00Z"
            try:
                with self.assertRaisesRegex(
                    LocalNoRebuildError, "creation identity changed"
                ):
                    observer.docker("volume", "rm", "lane-db")
            finally:
                observer.close_receipt()
            self.assertFalse(
                any(argv[:3] == ["docker", "volume", "rm"] for argv in calls)
            )

    def test_container_identity_and_bounds_are_required(self) -> None:
        good = {
            "Name": "/temporal-server",
            "Id": "c" * 64,
            "Image": PLATFORM_IMAGE_ID,
            "Config": {
                "Image": PLATFORM_IMAGE_ID,
                "Labels": {"runspindle.synthetic": "true"},
            },
            "State": {"Running": True},
            "HostConfig": {
                "ReadonlyRootfs": True,
                "PortBindings": {},
                "NetworkMode": "lane-net",
                "Memory": 1024**3,
                "NanoCpus": 2_000_000_000,
                "PidsLimit": 256,
                "SecurityOpt": ["no-new-privileges:true"],
                "CapDrop": ["ALL"],
            },
            "NetworkSettings": {"Networks": {"lane-net": {}}},
        }
        receipt = verify_live_container(
            good, name="temporal-server", image_id=PLATFORM_IMAGE_ID, network="lane-net"
        )
        self.assertEqual(receipt["container_id"], "c" * 64)
        bad = json.loads(json.dumps(good))
        bad["Image"] = CORE_IMAGE_ID
        with self.assertRaisesRegex(LocalNoRebuildError, "digest"):
            verify_live_container(
                bad,
                name="temporal-server",
                image_id=PLATFORM_IMAGE_ID,
                network="lane-net",
            )
        bad = json.loads(json.dumps(good))
        bad["HostConfig"]["PortBindings"] = {"7233/tcp": [{"HostPort": "7233"}]}
        with self.assertRaisesRegex(LocalNoRebuildError, "port"):
            verify_live_container(
                bad,
                name="temporal-server",
                image_id=PLATFORM_IMAGE_ID,
                network="lane-net",
            )

    def test_cleanup_requires_server_network_volume_clients_absent(self) -> None:
        events = [{"type": "lane_identity", "server": "server-1"}]
        for kind, name in (
            ("container", "server-1"),
            ("container", "client-1"),
            ("network", "net-1"),
            ("volume", "vol-1"),
        ):
            events.append(
                {
                    "type": "resource_created",
                    "kind": kind,
                    "name": name,
                    "status": "identity_verified",
                }
            )
            events.append(
                {
                    "type": "cleanup_readback",
                    "kind": kind,
                    "name": name,
                    "status": "verified_absent",
                }
            )
        receipt = validate_cleanup_events(events)
        self.assertEqual(receipt["container"], ["client-1", "server-1"])

    def test_cleanup_failure_or_wrong_server_check_cannot_pass(self) -> None:
        events = [{"type": "lane_identity", "server": "server-1"}]
        for kind, name in (
            ("container", "server-1"),
            ("network", "net-1"),
            ("volume", "vol-1"),
        ):
            events.extend(
                [
                    {
                        "type": "resource_created",
                        "kind": kind,
                        "name": name,
                        "status": "identity_verified",
                    },
                    {
                        "type": "cleanup_readback",
                        "kind": kind,
                        "name": name,
                        "status": "verified_absent",
                    },
                ]
            )
        bad = json.loads(json.dumps(events))
        bad[2]["status"] = "still_present"
        with self.assertRaisesRegex(LocalNoRebuildError, "failed"):
            validate_cleanup_events(bad)
        bad = [event for event in events if not (event["type"] == "lane_identity")]
        bad.insert(0, {"type": "lane_identity", "server": "lane-prefix-not-server"})
        with self.assertRaisesRegex(LocalNoRebuildError, "actual Temporal server"):
            validate_cleanup_events(bad)

    def test_complete_local_run_event_receipt_proves_no_build_and_exact_teardown(
        self,
    ) -> None:
        server, worker, network, volume = (
            "lane-server",
            "lane-worker",
            "lane-net",
            "lane-db",
        )
        server_receipt: dict[str, object] = {
            "port_bindings": [],
            "readonly_root": True,
            "memory_bytes": 1024**3,
            "nano_cpus": 2_000_000_000,
            "pids_limit": 256,
        }
        worker_receipt = dict(server_receipt)
        intents: list[dict[str, object]] = [
            {
                "type": "create_intent",
                "kind": kind,
                "name": name,
                "status": "durable_before_operation",
            }
            for kind, name in (
                ("container", server),
                ("container", worker),
                ("network", network),
                ("volume", volume),
            )
        ]
        events: list[dict[str, object]] = [
            {"type": "run_started", "status": "bounded_local_only"},
            {"type": "preflight", "status": "passed_policy_qualification_not_claimed"},
            {
                "type": "image_reuse",
                "image_id": PLATFORM_IMAGE_ID,
                "status": "verified_no_build",
            },
            {"type": "lane_identity", "server": server},
            *intents,
            {
                "type": "resource_created",
                "kind": "container",
                "name": server,
                "image_id": PLATFORM_IMAGE_ID,
                "receipt": server_receipt,
                "status": "identity_verified",
            },
            {
                "type": "resource_created",
                "kind": "container",
                "name": worker,
                "image_id": CORE_IMAGE_ID,
                "receipt": worker_receipt,
                "status": "identity_verified",
            },
            {
                "type": "resource_created",
                "kind": "network",
                "name": network,
                "internal": True,
                "gateway_mode": "isolated",
                "status": "identity_verified",
            },
            {
                "type": "resource_created",
                "kind": "volume",
                "name": volume,
                "status": "identity_verified",
            },
        ]
        for kind, name in (
            ("container", server),
            ("container", worker),
            ("network", network),
            ("volume", volume),
        ):
            events.append(
                {
                    "type": "cleanup_readback",
                    "kind": kind,
                    "name": name,
                    "status": "verified_absent",
                }
            )
        events.append({"type": "cleanup_summary", "status": "passed"})
        receipt = validate_no_rebuild_events(events)
        self.assertEqual(receipt["network"], [network])
        with self.assertRaisesRegex(LocalNoRebuildError, "cleanup summary"):
            validate_no_rebuild_events(events[:-1])
        bad = events + [
            {
                "type": "forbidden_operation",
                "operation": "build",
                "status": "rejected_before_execution",
            }
        ]
        with self.assertRaisesRegex(LocalNoRebuildError, "forbidden"):
            validate_no_rebuild_events(bad)

    def test_expired_deadline_blocks_observer_before_any_runner_call(self) -> None:
        calls: list[list[str]] = []
        with tempfile.TemporaryDirectory() as tmp:
            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=lambda argv, **kwargs: calls.append(argv),
                deadline_monotonic=0.0,
            )
            try:
                with self.assertRaisesRegex(LocalNoRebuildError, "deadline expired"):
                    observer.docker("ps")
            finally:
                observer.close_receipt()
        self.assertEqual(calls, [])

    def test_candidate_must_be_a_direct_child_of_exact_reviewed_head(self) -> None:
        def accepted(argv: list[str], **kwargs: object) -> SimpleNamespace:
            output = (
                "candidate-sha\n"
                if argv[-2:] == ["rev-parse", "HEAD"]
                else CORE_BASE + "\n"
            )
            return proc(argv, stdout=output)

        self.assertEqual(
            verify_core_candidate_parent(pathlib.Path("."), runner=accepted),
            "candidate-sha",
        )

        def wrong_parent(argv: list[str], **kwargs: object) -> SimpleNamespace:
            output = (
                "candidate-sha\n"
                if argv[-2:] == ["rev-parse", "HEAD"]
                else "15f4837eba5748105364e84f8d3a898774d1232e\n"
            )
            return proc(argv, stdout=output)

        with self.assertRaisesRegex(LocalNoRebuildError, "exact approved"):
            verify_core_candidate_parent(pathlib.Path("."), runner=wrong_parent)

    def test_candidate_rejects_unapproved_ancestry_and_failed_git_reads(self) -> None:
        approved = "2e93772b548c257225cc7750350a52a3a9d61d21"
        previous = "0ba8731525ded8680df6051f92ed916baa24d536"
        self.assertEqual(CORE_BASE, approved)
        for parents, head_status, parent_status in (
            (previous, 0, 0),
            ("", 0, 0),
            (approved + " " + previous, 0, 0),
            (previous + " " + approved, 0, 0),
            (approved, 1, 0),
            (approved, 0, 1),
        ):
            with self.subTest(
                parents=parents, head_status=head_status, parent_status=parent_status
            ):

                def read_git(argv: list[str], **kwargs: object) -> SimpleNamespace:
                    if argv[-2:] == ["rev-parse", "HEAD"]:
                        return proc(
                            argv, returncode=head_status, stdout="candidate-sha"
                        )
                    return proc(argv, returncode=parent_status, stdout=parents)

                with self.assertRaisesRegex(LocalNoRebuildError, "exact approved"):
                    verify_core_candidate_parent(pathlib.Path("."), runner=read_git)

        def non_text_head(argv: list[str], **kwargs: object) -> SimpleNamespace:
            if argv[-2:] == ["rev-parse", "HEAD"]:
                return SimpleNamespace(returncode=0, stdout=b"candidate-sha")
            return proc(argv, stdout=approved)

        with self.assertRaisesRegex(LocalNoRebuildError, "must be text"):
            verify_core_candidate_parent(pathlib.Path("."), runner=non_text_head)

    def test_real_candidate_entrypoint_supervises_positive_timeout_cleanup_and_final_fallback(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            for mode in ("positive", "timeout", "stubborn"):
                marker = pathlib.Path(tmp) / f"{mode}.receipt"
                result = subprocess.run(
                    [
                        sys.executable,
                        "tools/orchestration_candidate.py",
                        "--fixture-supervisor",
                        mode,
                        "--fixture-marker",
                        str(marker),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=5,
                    check=False,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                receipt = json.loads(result.stdout)
                self.assertEqual(receipt["observed"]["status"], receipt["expected"])
                if mode == "timeout":
                    self.assertEqual(receipt["cleanup_receipt"], "cleanup-receipt")
                if mode == "stubborn":
                    self.assertEqual(receipt["observed"]["final_fallback"], "SIGKILL")

    def test_local_static_runtime_manifest_validation_never_invokes_runner(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp) / "source"
            prepared = pathlib.Path(tmp) / "prepared"
            root.mkdir()
            prepared.mkdir()
            for relative, content in {
                "Cargo.toml": "[package]\nname='fixture'\n",
                "Cargo.lock": "version = 3\n",
                "temporal/toolchain.json": "{}\n",
                "src/main.rs": "fn main() {}\n",
                "docs/runtime-dependencies.json": "{}\n",
            }.items():
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content)
            source_hashes = {
                relative: hashlib.sha256((root / relative).read_bytes()).hexdigest()
                for relative in (
                    "Cargo.toml",
                    "Cargo.lock",
                    "temporal/toolchain.json",
                    "src/main.rs",
                )
            }
            declared = {
                "image_id": "sha256:" + "1" * 64,
                "binary_sha256": "2" * 64,
                "source_hashes": source_hashes,
                "dependency_inventory_sha256": hashlib.sha256(
                    (root / "docs/runtime-dependencies.json").read_bytes()
                ).hexdigest(),
            }
            manifest_path = pathlib.Path(tmp) / "candidate.json"
            manifest_path.write_text(json.dumps(declared))
            (prepared / "manifest.json").write_text(json.dumps(declared))

            def forbidden_runner(*args: object, **kwargs: object) -> NoReturn:
                raise AssertionError(
                    "static local validation must not invoke Docker or another process"
                )

            validated = validate_runtime_artifact(
                root,
                prepared,
                candidate_manifest=manifest_path,
                runner=forbidden_runner,
                inspect_image=False,
                inspect_binary=False,
            )
            self.assertEqual(validated, declared)

    def test_timed_out_create_is_custodied_and_reconciled_without_retry(self) -> None:
        for kind in ("container", "network", "volume"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as tmp:
                name = {
                    "container": "lane-server",
                    "network": "lane-net",
                    "volume": "lane-db",
                }[kind]
                calls: list[list[str]] = []
                observer = None

                def runner(
                    argv: list[str], **kwargs: Unpack[_RunOptions]
                ) -> SimpleNamespace:
                    calls.append(argv)
                    create_cmd = len(argv) > 1 and (
                        argv[1] == "run"
                        or argv[1:3] in (["network", "create"], ["volume", "create"])
                    )
                    if create_cmd and name in argv:
                        lines = (
                            pathlib.Path(tmp, "events.jsonl").read_text().splitlines()
                        )
                        self.assertTrue(
                            any(
                                json.loads(line).get("type") == "create_intent"
                                for line in lines
                            )
                        )
                        self.assertTrue(
                            any(
                                str(arg).startswith("runspindle.local_owner=")
                                for arg in argv
                            )
                        )
                        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
                    if argv[:3] == ["docker", "context", "show"]:
                        return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                    if argv[:3] == ["docker", "info", "--format"]:
                        return proc(
                            argv,
                            stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                        )
                    if argv[:3] == ["docker", "ps", "-aq"]:
                        return proc(argv)
                    raise AssertionError(f"unexpected command {argv}")

                observer = LocalDockerObserver(
                    pathlib.Path(tmp) / "events.jsonl",
                    runner=runner,
                    disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
                )
                observer.track_lane(
                    network="lane-net", volume="lane-db", server="lane-server"
                )
                if kind == "container":
                    command: tuple[str, ...] = (
                        "run",
                        "--pull",
                        "never",
                        "--name",
                        name,
                        "--network",
                        "lane-net",
                        "--detach",
                        PLATFORM_IMAGE_ID,
                    )
                elif kind == "network":
                    command = (
                        "network",
                        "create",
                        "--internal",
                        "--opt",
                        "com.docker.network.bridge.gateway_mode_ipv4=isolated",
                        "--label",
                        "runspindle.synthetic=true",
                        name,
                    )
                else:
                    command = (
                        "volume",
                        "create",
                        "--label",
                        "runspindle.synthetic=true",
                        name,
                    )
                with mock.patch.object(
                    observer,
                    "_inspect",
                    new=lambda observed_kind, observed_name: (1, None),
                ):
                    try:
                        with self.assertRaises(subprocess.TimeoutExpired):
                            observer.docker(*command)
                    finally:
                        observer.close_receipt()
                events = [
                    json.loads(line)
                    for line in pathlib.Path(tmp, "events.jsonl")
                    .read_text()
                    .splitlines()
                ]
                self.assertEqual(
                    sum(row.get("type") == "create_intent" for row in events), 1
                )
                self.assertEqual(
                    sum(row.get("type") == "create_reconciliation" for row in events), 1
                )
                self.assertLess(
                    next(
                        i
                        for i, row in enumerate(events)
                        if row.get("type") == "create_intent"
                    ),
                    next(
                        i
                        for i, row in enumerate(events)
                        if row.get("type") == "docker_operation"
                        and row.get("status") == "timeout"
                    ),
                )
                self.assertEqual(sum(("run" in c or "create" in c) for c in calls), 1)

    def test_interrupted_create_is_reconciled_and_never_retried(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            creates: list[list[str]] = []

            def runner(argv: list[str], **kwargs: object) -> SimpleNamespace:
                if len(argv) > 1 and argv[1] == "run":
                    creates.append(argv)
                    raise KeyboardInterrupt()
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(
                        argv,
                        stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                    )
                if argv[:3] == ["docker", "ps", "-aq"]:
                    return proc(argv)
                raise AssertionError(f"unexpected command {argv}")

            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            observer.track_lane(
                network="lane-net", volume="lane-db", server="lane-server"
            )
            with mock.patch.object(observer, "_inspect", new=lambda *_: (1, None)):
                try:
                    with self.assertRaises(KeyboardInterrupt):
                        observer.docker(
                            "run",
                            "--pull",
                            "never",
                            "--name",
                            "lane-server",
                            "--network",
                            "lane-net",
                            "--detach",
                            PLATFORM_IMAGE_ID,
                        )
                finally:
                    observer.close_receipt()
            self.assertEqual(len(creates), 1)
            events = [
                json.loads(line)
                for line in pathlib.Path(tmp, "events.jsonl").read_text().splitlines()
            ]
            self.assertIn(
                "interrupted_reply_unknown",
                [
                    row.get("status")
                    for row in events
                    if row.get("type") == "create_result"
                ],
            )
            self.assertIn(
                "confirmed_absent_no_retry",
                [
                    row.get("status")
                    for row in events
                    if row.get("type") == "create_reconciliation"
                ],
            )

    def test_partial_create_reconciles_only_exact_run_labeled_identity(self) -> None:
        for kind in ("container", "network", "volume"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as tmp:
                name = {
                    "container": "lane-server",
                    "network": "lane-net",
                    "volume": "lane-db",
                }[kind]
                create_calls: list[list[str]] = []

                def runner(
                    argv: list[str], **kwargs: Unpack[_RunOptions]
                ) -> SimpleNamespace:
                    if len(argv) > 1 and (
                        argv[1] == "run"
                        or argv[1:3] in (["network", "create"], ["volume", "create"])
                    ):
                        create_calls.append(argv)
                        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
                    if argv[:3] == ["docker", "context", "show"]:
                        return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                    if argv[:3] == ["docker", "info", "--format"]:
                        return proc(
                            argv,
                            stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                        )
                    if argv[:3] == ["docker", "ps", "-aq"]:
                        return proc(argv)
                    raise AssertionError(f"unexpected command {argv}")

                observer = LocalDockerObserver(
                    pathlib.Path(tmp) / "events.jsonl",
                    runner=runner,
                    disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
                )
                observer.track_lane(
                    network="lane-net", volume="lane-db", server="lane-server"
                )
                token_labels = {
                    "runspindle.synthetic": "true",
                    "runspindle.local_run": observer.run_id,
                    "runspindle.local_owner": observer.owner_token,
                }
                identity = "a" * 64
                if kind == "container":
                    inspected: dict[str, object] = {
                        "Name": "/lane-server",
                        "Id": identity,
                        "Image": PLATFORM_IMAGE_ID,
                        "Config": {"Image": PLATFORM_IMAGE_ID, "Labels": token_labels},
                        "State": {"Running": True},
                        "HostConfig": {
                            "ReadonlyRootfs": True,
                            "PortBindings": {},
                            "NetworkMode": "lane-net",
                            "Memory": 1024**3,
                            "NanoCpus": 2_000_000_000,
                            "PidsLimit": 256,
                            "SecurityOpt": ["no-new-privileges:true"],
                            "CapDrop": ["ALL"],
                        },
                        "NetworkSettings": {"Networks": {"lane-net": {}}},
                    }
                elif kind == "network":
                    inspected = {
                        "Name": name,
                        "Id": identity,
                        "Internal": True,
                        "Options": {
                            "com.docker.network.bridge.gateway_mode_ipv4": "isolated"
                        },
                        "Labels": token_labels,
                    }
                else:
                    inspected = {
                        "Name": name,
                        "CreatedAt": time.strftime(
                            "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 5)
                        ),
                        "Labels": token_labels,
                    }
                inspect_count = 0

                def inspect_resource(
                    observed_kind: str, observed_name: str
                ) -> tuple[int, dict[str, object] | None]:
                    nonlocal inspect_count
                    inspect_count += 1
                    return (1, None) if inspect_count == 1 else (0, inspected)

                with mock.patch.object(observer, "_inspect", new=inspect_resource):
                    if kind == "container":
                        command: tuple[str, ...] = (
                            "run",
                            "--pull",
                            "never",
                            "--name",
                            name,
                            "--network",
                            "lane-net",
                            "--detach",
                            PLATFORM_IMAGE_ID,
                        )
                    elif kind == "network":
                        command = (
                            "network",
                            "create",
                            "--internal",
                            "--opt",
                            "com.docker.network.bridge.gateway_mode_ipv4=isolated",
                            "--label",
                            "runspindle.synthetic=true",
                            name,
                        )
                    else:
                        command = (
                            "volume",
                            "create",
                            "--label",
                            "runspindle.synthetic=true",
                            name,
                        )
                    try:
                        with self.assertRaises(subprocess.TimeoutExpired):
                            observer.docker(*command)
                    finally:
                        observer.close_receipt()
                self.assertEqual(
                    len(create_calls), 1, "an uncertain operation must never be retried"
                )
                self.assertEqual(
                    observer.current_ids[kind][name],
                    name if kind == "volume" else identity,
                )
                events = [
                    json.loads(line)
                    for line in pathlib.Path(tmp, "events.jsonl")
                    .read_text()
                    .splitlines()
                ]
                self.assertIn(
                    "exact_owned_identity_confirmed_no_retry",
                    [
                        row.get("status")
                        for row in events
                        if row.get("type") == "create_reconciliation"
                    ],
                )
                self.assertTrue(
                    any(
                        row.get("type") == "resource_created"
                        and row.get("status") == "identity_verified"
                        for row in events
                    )
                )

    def test_foreign_identity_after_unknown_create_is_not_registered_or_removed(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            create_calls: list[list[str]] = []

            def runner(
                argv: list[str], **kwargs: Unpack[_RunOptions]
            ) -> SimpleNamespace:
                if len(argv) > 1 and argv[1] == "run":
                    create_calls.append(argv)
                    raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(
                        argv,
                        stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n",
                    )
                if argv[:3] == ["docker", "ps", "-aq"]:
                    return proc(argv)
                raise AssertionError(f"unexpected command {argv}")

            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl",
                runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            observer.track_lane(
                network="lane-net", volume="lane-db", server="lane-server"
            )
            foreign: dict[str, object] = {
                "Name": "/lane-server",
                "Id": "b" * 64,
                "Image": PLATFORM_IMAGE_ID,
                "Config": {
                    "Image": PLATFORM_IMAGE_ID,
                    "Labels": {
                        "runspindle.synthetic": "true",
                        "runspindle.local_run": "other",
                        "runspindle.local_owner": "other",
                    },
                },
                "State": {"Running": True},
                "HostConfig": {
                    "ReadonlyRootfs": True,
                    "PortBindings": {},
                    "NetworkMode": "lane-net",
                    "Memory": 1024**3,
                    "NanoCpus": 2_000_000_000,
                    "PidsLimit": 256,
                    "SecurityOpt": ["no-new-privileges:true"],
                    "CapDrop": ["ALL"],
                },
                "NetworkSettings": {"Networks": {"lane-net": {}}},
            }
            count = 0

            def inspect_resource(*_: str) -> tuple[int, dict[str, object] | None]:
                nonlocal count
                count += 1
                return (1, None) if count == 1 else (0, foreign)

            with mock.patch.object(observer, "_inspect", new=inspect_resource):
                try:
                    with self.assertRaisesRegex(
                        LocalNoRebuildError, "foreign or unowned"
                    ):
                        observer.docker(
                            "run",
                            "--pull",
                            "never",
                            "--name",
                            "lane-server",
                            "--network",
                            "lane-net",
                            "--detach",
                            PLATFORM_IMAGE_ID,
                        )
                finally:
                    observer.close_receipt()
            self.assertEqual(len(create_calls), 1)
            self.assertNotIn("lane-server", observer.current_ids["container"])
            self.assertFalse(any("rm" in call for call in create_calls))


if __name__ == "__main__":
    unittest.main()
