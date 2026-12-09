from __future__ import annotations

import json
import pathlib
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from tools.temporal_local_no_rebuild import (
    CORE_IMAGE_ID,
    EXPECTED_CONTEXT,
    EXPECTED_DAEMON_ID,
    PLATFORM_IMAGE_ID,
    LocalDockerObserver,
    LocalNoRebuildError,
    PLATFORM_COMMIT,
    PLATFORM_LANE_SHA256,
    PLATFORM_PREPARED_SHA256,
    PRIOR_LOCAL_RECEIPT_SHA256,
    sha256_bytes,
    inspect_pinned_image,
    run_after_verified_preflight,
    validate_cleanup_events,
    validate_no_rebuild_events,
    verify_live_container,
    verify_prior_receipt,
    verify_daemon,
)
from tools.orchestration_candidate import read_event_receipt


def proc(argv: list[str], *, returncode: int = 0, stdout: str = "", stderr: str = ""):
    return SimpleNamespace(args=argv, returncode=returncode, stdout=stdout, stderr=stderr)


def image_document(image_id: str = PLATFORM_IMAGE_ID, arch: str = "amd64") -> dict:
    return {"Id": image_id, "Os": "linux", "Architecture": arch, "RepoDigests": []}


class TemporalLocalNoRebuildTests(unittest.TestCase):
    def test_mutable_or_off_by_one_reference_is_rejected_before_inspect(self):
        calls = []

        def runner(argv, **kwargs):
            calls.append(argv)
            return proc(argv, stdout=json.dumps(image_document()))

        with self.assertRaisesRegex(LocalNoRebuildError, "mutable"):
            inspect_pinned_image("runspindle-temporal:latest", PLATFORM_IMAGE_ID, runner=runner)
        off_by_one = PLATFORM_IMAGE_ID[:-1] + ("0" if PLATFORM_IMAGE_ID[-1] != "0" else "1")
        with self.assertRaisesRegex(LocalNoRebuildError, "differs from the pinned"):
            inspect_pinned_image(off_by_one, PLATFORM_IMAGE_ID, runner=runner)
        self.assertEqual(calls, [])

    def test_confirmed_config_and_architecture_mismatches_fail(self):
        cases = [
            image_document(CORE_IMAGE_ID),
            image_document(PLATFORM_IMAGE_ID, "arm64"),
            {"Id": PLATFORM_IMAGE_ID, "Os": "linux", "Architecture": "amd64"},
        ]
        for document in cases:
            with self.subTest(document=document):
                calls = []

                def runner(argv, **kwargs):
                    calls.append(argv)
                    return proc(argv, stdout=json.dumps(document))

                with self.assertRaises(LocalNoRebuildError):
                    inspect_pinned_image(PLATFORM_IMAGE_ID, PLATFORM_IMAGE_ID, runner=runner)
                self.assertEqual(len(calls), 1)

    def test_valid_exact_config_receipt_is_sanitized(self):
        def runner(argv, **kwargs):
            return proc(argv, stdout=json.dumps(image_document()))

        self.assertEqual(
            inspect_pinned_image(PLATFORM_IMAGE_ID, PLATFORM_IMAGE_ID, runner=runner),
            {"image_id": PLATFORM_IMAGE_ID, "os": "linux", "architecture": "amd64", "repo_digests": []},
        )

    def test_prior_receipt_must_bind_exact_platform_and_all_four_cases(self):
        raw = b"fixture receipt bytes"
        cases = [{"case": name, "status": "passed", "cleanup": "verified_at_lane_teardown"} for name in ("retry", "cancellation", "replay", "identity")]
        report = {
            "core_commit": "5b5af3636cf490bf51a76e6e6f9109a6ef3c3a68",
            "status": "passed",
            "evidence_class": "offline_candidate",
            "live_acceptance": "not_run",
            "preflight": {"platform_commit": PLATFORM_COMMIT, "platform_lane_sha256": PLATFORM_LANE_SHA256, "platform_prepared_manifest_sha256": PLATFORM_PREPARED_SHA256},
            "harness": {"status": "passed", "cleanup": "passed", "live_acceptance": "not_run", "core_temporal_contracts": {"status": "passed", "core_base_commit": "5b5af3636cf490bf51a76e6e6f9109a6ef3c3a68", "platform_commit": PLATFORM_COMMIT, "platform_prepared_manifest_sha256": PLATFORM_PREPARED_SHA256, "cases": cases}},
        }
        with mock.patch("tools.temporal_local_no_rebuild.PRIOR_LOCAL_RECEIPT_SHA256", sha256_bytes(raw)):
            verify_prior_receipt(report, raw)
            bad = json.loads(json.dumps(report))
            bad["harness"]["core_temporal_contracts"]["platform_prepared_manifest_sha256"] = "0" * 64
            with self.assertRaisesRegex(LocalNoRebuildError, "four clean"):
                verify_prior_receipt(bad, raw)
            with self.assertRaisesRegex(LocalNoRebuildError, "digest differs"):
                verify_prior_receipt(report, raw + b"tampered")

    def test_bad_preflight_never_calls_runtime(self):
        runtime_calls = []

        def bad_preflight():
            raise LocalNoRebuildError("bad image pin")

        with self.assertRaisesRegex(LocalNoRebuildError, "bad image pin"):
            run_after_verified_preflight(bad_preflight, lambda _: runtime_calls.append("run"))
        self.assertEqual(runtime_calls, [])

    def test_daemon_or_headroom_mismatch_blocks_runtime_before_image_inspect(self):
        runtime_calls = []
        calls = []

        def wrong_daemon(argv, **kwargs):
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

        def expected_daemon(argv, **kwargs):
            if argv[:3] == ["docker", "context", "show"]:
                return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
            return proc(argv, stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n")

        with self.assertRaisesRegex(LocalNoRebuildError, "30 GiB reserve"):
            run_after_verified_preflight(
                lambda: verify_daemon(runner=expected_daemon, disk_usage=lambda _: SimpleNamespace(free=30 * 1024**3 - 1)),
                lambda _: runtime_calls.append("run"),
            )
        self.assertEqual(runtime_calls, [])

    def test_build_is_rejected_before_runner_and_recorded_as_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = []
            observer = LocalDockerObserver(pathlib.Path(tmp) / "events.jsonl", runner=lambda argv, **kw: calls.append(argv))
            try:
                with self.assertRaisesRegex(LocalNoRebuildError, "forbidden"):
                    observer.docker("build", "--network", "none")
            finally:
                observer.close_receipt()
            self.assertEqual(calls, [])
            events = [json.loads(line) for line in (pathlib.Path(tmp) / "events.jsonl").read_text().splitlines()]
            self.assertEqual(events[-1]["status"], "rejected_before_execution")

    def test_malformed_event_receipt_is_preserved_as_a_failed_event(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "events.jsonl"
            path.write_text('{"type":"ok"}\nnot-json\n[]\n')
            events = read_event_receipt(path)
            self.assertEqual(events[0], {"type": "ok"})
            self.assertEqual([event["type"] for event in events[1:]], ["receipt_parse_error", "receipt_parse_error"])
            with self.assertRaises(LocalNoRebuildError):
                validate_no_rebuild_events(events)

    def test_foreign_temporal_lane_blocks_without_mutating_resources(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = []

            def runner(argv, **kwargs):
                calls.append(argv)
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(argv, stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n")
                if argv[:3] == ["docker", "ps", "-aq"]:
                    return proc(argv, stdout="foreign-id\n")
                if argv[:3] == ["docker", "inspect", "--format"]:
                    return proc(argv, stdout="runspindle-temporal-root-owned\n")
                raise AssertionError(f"unexpected Docker operation: {argv}")

            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl", runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            try:
                with self.assertRaisesRegex(LocalNoRebuildError, "another Temporal lane"):
                    observer.docker("ps")
            finally:
                observer.close_receipt()
            self.assertEqual(len(calls), 4)
            self.assertFalse(any(argv[1] in ("rm", "stop", "kill") for argv in calls if len(argv) > 1))

    def test_unknown_resource_is_never_removed(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = []

            def runner(argv, **kwargs):
                calls.append(argv)
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(argv, stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n")
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                return proc(argv, returncode=1, stderr="Error: No such object: foreign-container\n")

            observer = LocalDockerObserver(pathlib.Path(tmp) / "events.jsonl", runner=runner, disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3))
            try:
                with self.assertRaisesRegex(LocalNoRebuildError, "not created by this run"):
                    observer.docker("rm", "--force", "foreign-container")
            finally:
                observer.close_receipt()
            self.assertNotIn(["docker", "rm", "--force", "foreign-container"], calls)

    def test_replaced_volume_identity_is_never_removed(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = []
            def runner(argv, **kwargs):
                calls.append(argv)
                if argv[:3] == ["docker", "context", "show"]:
                    return proc(argv, stdout=EXPECTED_CONTEXT + "\n")
                if argv[:3] == ["docker", "info", "--format"]:
                    return proc(argv, stdout=f"{EXPECTED_DAEMON_ID}|linux|x86_64|/var/lib/docker\n")
                if argv[:3] == ["docker", "volume", "inspect"]:
                    return proc(argv, stdout=json.dumps([{"Name": "lane-db", "CreatedAt": "2099-01-01T00:00:00Z"}]))
                raise AssertionError(f"unexpected Docker operation: {argv}")
            observer = LocalDockerObserver(
                pathlib.Path(tmp) / "events.jsonl", runner=runner,
                disk_usage=lambda _: SimpleNamespace(free=40 * 1024**3),
            )
            observer.expected["volume"].add("lane-db")
            observer.current_ids["volume"]["lane-db"] = "lane-db"
            observer.volume_created_at["lane-db"] = "2026-12-09T00:00:00Z"
            try:
                with self.assertRaisesRegex(LocalNoRebuildError, "creation identity changed"):
                    observer.docker("volume", "rm", "lane-db")
            finally:
                observer.close_receipt()
            self.assertFalse(any(argv[:3] == ["docker", "volume", "rm"] for argv in calls))

    def test_container_identity_and_bounds_are_required(self):
        good = {
            "Name": "/temporal-server",
            "Id": "c" * 64,
            "Image": PLATFORM_IMAGE_ID,
            "Config": {"Image": PLATFORM_IMAGE_ID, "Labels": {"runspindle.synthetic": "true"}},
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
        receipt = verify_live_container(good, name="temporal-server", image_id=PLATFORM_IMAGE_ID, network="lane-net")
        self.assertEqual(receipt["container_id"], "c" * 64)
        bad = json.loads(json.dumps(good))
        bad["Image"] = CORE_IMAGE_ID
        with self.assertRaisesRegex(LocalNoRebuildError, "digest"):
            verify_live_container(bad, name="temporal-server", image_id=PLATFORM_IMAGE_ID, network="lane-net")
        bad = json.loads(json.dumps(good))
        bad["HostConfig"]["PortBindings"] = {"7233/tcp": [{"HostPort": "7233"}]}
        with self.assertRaisesRegex(LocalNoRebuildError, "port"):
            verify_live_container(bad, name="temporal-server", image_id=PLATFORM_IMAGE_ID, network="lane-net")

    def test_cleanup_requires_server_network_volume_clients_absent(self):
        events = [{"type": "lane_identity", "server": "server-1"}]
        for kind, name in (("container", "server-1"), ("container", "client-1"), ("network", "net-1"), ("volume", "vol-1")):
            events.append({"type": "resource_created", "kind": kind, "name": name, "status": "identity_verified"})
            events.append({"type": "cleanup_readback", "kind": kind, "name": name, "status": "verified_absent"})
        receipt = validate_cleanup_events(events)
        self.assertEqual(receipt["container"], ["client-1", "server-1"])

    def test_cleanup_failure_or_wrong_server_check_cannot_pass(self):
        events = [{"type": "lane_identity", "server": "server-1"}]
        for kind, name in (("container", "server-1"), ("network", "net-1"), ("volume", "vol-1")):
            events.extend([
                {"type": "resource_created", "kind": kind, "name": name, "status": "identity_verified"},
                {"type": "cleanup_readback", "kind": kind, "name": name, "status": "verified_absent"},
            ])
        bad = json.loads(json.dumps(events))
        bad[2]["status"] = "still_present"
        with self.assertRaisesRegex(LocalNoRebuildError, "failed"):
            validate_cleanup_events(bad)
        bad = [event for event in events if not (event["type"] == "lane_identity")]
        bad.insert(0, {"type": "lane_identity", "server": "lane-prefix-not-server"})
        with self.assertRaisesRegex(LocalNoRebuildError, "actual Temporal server"):
            validate_cleanup_events(bad)

    def test_complete_local_run_event_receipt_proves_no_build_and_exact_teardown(self):
        server, worker, network, volume = "lane-server", "lane-worker", "lane-net", "lane-db"
        server_receipt = {"port_bindings": [], "readonly_root": True, "memory_bytes": 1024**3, "nano_cpus": 2_000_000_000, "pids_limit": 256}
        worker_receipt = dict(server_receipt)
        events = [
            {"type": "run_started", "status": "bounded_local_only"},
            {"type": "preflight", "status": "passed_policy_qualification_not_claimed"},
            {"type": "image_reuse", "image_id": PLATFORM_IMAGE_ID, "status": "verified_no_build"},
            {"type": "lane_identity", "server": server},
            {"type": "resource_created", "kind": "container", "name": server, "image_id": PLATFORM_IMAGE_ID, "receipt": server_receipt, "status": "identity_verified"},
            {"type": "resource_created", "kind": "container", "name": worker, "image_id": CORE_IMAGE_ID, "receipt": worker_receipt, "status": "identity_verified"},
            {"type": "resource_created", "kind": "network", "name": network, "internal": True, "gateway_mode": "isolated", "status": "identity_verified"},
            {"type": "resource_created", "kind": "volume", "name": volume, "status": "identity_verified"},
        ]
        for kind, name in (("container", server), ("container", worker), ("network", network), ("volume", volume)):
            events.append({"type": "cleanup_readback", "kind": kind, "name": name, "status": "verified_absent"})
        receipt = validate_no_rebuild_events(events)
        self.assertEqual(receipt["network"], [network])
        bad = events + [{"type": "forbidden_operation", "operation": "build", "status": "rejected_before_execution"}]
        with self.assertRaisesRegex(LocalNoRebuildError, "forbidden"):
            validate_no_rebuild_events(bad)


if __name__ == "__main__":
    unittest.main()
