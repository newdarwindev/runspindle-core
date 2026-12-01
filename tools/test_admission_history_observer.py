"""Offline controls for the observer used by the history-loss service test."""

import base64
import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import admission_history_loss as loss  # noqa: E402
from tools.test_host_runtime import admission  # noqa: E402


class HistoryObserver(unittest.TestCase):
    def test_first_requests_keep_delivery_task_and_revision(self) -> None:
        request: loss.Json = {
            "version": "runspindle.integration.v1",
            "admission": admission(17),
        }
        cases = dict(loss.variants(request))
        self.assertEqual(cases["original"], request)
        for case, keys in [
            ("operation_and_digest", {"normalized_digest", "operation_id"}),
            ("digest_only", {"normalized_digest"}),
        ]:
            self.assertEqual(
                {
                    k
                    for k in request["admission"]
                    if cases[case]["admission"][k] != request["admission"][k]
                },
                keys,
            )

    def test_error_must_identify_a_missing_workflow_execution(self) -> None:
        missing = (
            "Workflow executionsRow not found.  WorkflowId: registry, RunId: missing"
        )
        explicit = "rpc error: code = NotFound desc = " + missing
        cli = subprocess.CompletedProcess(["temporal"], 1, "", explicit)
        self.assertEqual(loss.cli_missing(cli), explicit)

        def failure(message: str) -> str:
            raise RuntimeError(message)

        tonic = (
            "client failed with exit 1: Error: code: 'Some requested entity was not found', message: "
            + missing
        )
        self.assertEqual(loss.core_missing(lambda: failure(tonic)), tonic)
        with self.assertRaises(AssertionError):
            loss.core_missing(lambda: {"status": "denied"})
        with self.assertRaises(AssertionError):
            loss.core_missing(
                lambda: failure("client failed with exit 1: code: Internal " + missing)
            )
        for contradictory in (
            "Internal",
            "PermissionDenied",
            "InvalidArgument",
            "FailedPrecondition",
            "Unauthenticated",
            "Canceled",
            "NotFoundish",
            "7",
        ):
            for msg in (
                "code = " + contradictory + " " + missing,
                explicit + "; caused by code: " + contradictory,
                "code: " + contradictory + " wrapped " + explicit,
            ):
                with self.subTest(msg=msg), self.assertRaises(AssertionError):
                    loss.cli_missing(
                        subprocess.CompletedProcess(["temporal"], 1, "", msg)
                    )
        for code, msg in [
            (0, explicit),
            (1, missing),
            (1, "update not found"),
            (1, "context deadline exceeded"),
            (1, "rpc error: code = Unavailable: " + missing),
            (1, "No such container"),
        ]:
            with self.subTest(msg=msg), self.assertRaises(AssertionError):
                loss.cli_missing(
                    subprocess.CompletedProcess(["temporal"], code, "", msg)
                )

    def test_statusless_cli_needs_independent_typed_workflow_not_found(self) -> None:
        message = "Workflow execution not found"
        cli = subprocess.CompletedProcess(["temporal"], 1, "", "Error: " + message)
        typed: loss.Json = {"grpc_status": 5, "observation": {"message": message}}
        self.assertEqual(loss.cli_missing(cli, typed), "Error: " + message)
        for code in (0, 1, 3, 7, 9, 13, 16, False, "5"):
            with self.subTest(code=code), self.assertRaises(AssertionError):
                loss.cli_missing(cli, dict(typed, grpc_status=code))
        with self.assertRaises(AssertionError):
            loss.cli_missing(
                cli, dict(typed, observation={"message": "update not found"})
            )
        for suffix in (
            "; caused by code: Internal",
            "; grpc-status=7",
            "; status: OK",
            "; code: ?",
        ):
            with self.subTest(suffix=suffix), self.assertRaises(AssertionError):
                loss.cli_missing(
                    subprocess.CompletedProcess(["temporal"], 1, "", message + suffix),
                    typed,
                )

    def test_exec_uses_only_the_observed_worker_and_full_locator(self) -> None:
        class Lane:
            def exec_client(
                self, worker: str, args: list[str], deadline: int
            ) -> subprocess.CompletedProcess[str]:
                self.call = (worker, args, deadline)
                return subprocess.CompletedProcess(args, 0, json.dumps(self.report), "")

            report: loss.Json

        fixture = Lane()
        fixture.report = {
            "method": "poll",
            "namespace": "default",
            "workflow_id": "admission-registry",
            "run_id": "old",
            "update_id": "original",
            "grpc_status": 5,
            "observation": {"message": "Workflow execution not found"},
        }
        loss.probe(
            fixture, "owned-worker", "poll", "admission-registry", "old", "original"
        )
        self.assertEqual(
            fixture.call,
            (
                "owned-worker",
                [
                    "/history-loss-observer",
                    "poll",
                    "admission-registry",
                    "old",
                    "original",
                ],
                12,
            ),
        )
        for field, wrong in (
            ("run_id", "replacement"),
            ("workflow_id", "other"),
            ("method", "show"),
            ("update_id", None),
            ("namespace", "other"),
            ("grpc_status", True),
        ):
            original = fixture.report
            fixture.report = dict(original, **{field: wrong})
            with self.subTest(field=field), self.assertRaises(AssertionError):
                loss.probe(
                    fixture,
                    "owned-worker",
                    "poll",
                    "admission-registry",
                    "old",
                    "original",
                )
            fixture.report = original

    def test_observer_binary_and_source_require_separately_reviewed_record(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("docs", "examples", "prepared", "mounted"):
                (root / name).mkdir()
            evidence = root / "docs/history-loss-build.json"
            source = root / "examples/history_loss_observer.rs"
            helper = root / "prepared/history-loss-observer"
            source.write_bytes(b"synthetic observer source")
            helper.write_bytes(b"synthetic binary")
            manifest = dict(
                features="delivery-runtime",
                builder_image_id="builder",
                builder_architecture="linux/x86_64",
            )
            observer = dict(
                source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                binary_sha256=hashlib.sha256(helper.read_bytes()).hexdigest(),
                builder_image_id="builder",
                architecture="linux/x86_64",
            )
            evidence.write_text(
                json.dumps(dict(schema_version=1, runtime=manifest, observer=observer))
            )
            mount, identity = loss.verified_observer(
                root, root / "prepared", root / "mounted", manifest
            )
            self.assertTrue(mount["read_only"])
            self.assertEqual(identity, observer)
            self.assertEqual(Path(mount["source"]).read_bytes(), helper.read_bytes())
            helper.write_bytes(b"replaced")
            (root / "second").mkdir()
            with self.assertRaises(AssertionError):
                loss.verified_observer(
                    root, root / "prepared", root / "second", manifest
                )
            source.write_bytes(b"altered")
            with self.assertRaises(AssertionError):
                loss.verified_observer(
                    root, root / "prepared", root / "second", manifest
                )

    def test_marker_requires_typed_completed_payload(self) -> None:
        reply = {"status": "denied", "job_id": None}
        payload = {"data": base64.b64encode(json.dumps(reply).encode()).decode()}
        success = {"outcome": {"value": {"Success": {"payloads": [payload]}}}}
        self.assertEqual(loss.update_reply(success), reply)
        with self.assertRaises(KeyError):
            loss.update_reply({"outcome": {"value": {"Failure": {}}}})
        with self.assertRaises(AssertionError):
            loss.update_reply({"outcome": {"value": {"Success": {"payloads": []}}}})

    def test_source_requires_matching_peer_host_and_terminal_bindings(self) -> None:
        requests = tuple({"admission": admission(i)} for i in (17, 18))
        baseline: loss.Ledger = ([], [], [])
        entries = {}
        for i, request in enumerate(requests):
            a = request["admission"]
            binding = {
                k: a[k]
                for k in (
                    "task_id",
                    "revision",
                    "operation_id",
                    "policy_revision",
                    "host_id",
                    "workspace_id",
                    "lease_epoch",
                )
            }
            baseline[0].append((i + 1, "launch", json.dumps(binding)))
            observation = {
                "binding": binding,
                "native_session_id": "session",
                "terminal": "Completed",
            }
            baseline[1].append((a["operation_id"], json.dumps(observation)))
            entries[a["operation_id"]] = {
                "binding": binding,
                "native_session_id": "session",
                "execution": {"Terminal": "Completed"},
            }
        baseline[2].append((1, 1, 2, json.dumps({"entries": entries}).encode()))
        pair = (requests[0], requests[1])
        loss.original_observations(baseline, pair)
        session = json.loads(baseline[1][0][1])
        session["binding"]["host_id"] = "wrong"
        baseline[1][0] = (baseline[1][0][0], json.dumps(session))
        with self.assertRaises(AssertionError):
            loss.original_observations(baseline, pair)

    def test_surviving_ledger_counts_duplicate_attempts_and_changed_observations(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp)
            with closing(sqlite3.connect(source / "host.sqlite")) as db:
                db.execute("CREATE TABLE host_state(id,version,generation,state)")
                db.execute("INSERT INTO host_state VALUES(1,1,1,?)", (b"state",))
                db.commit()
            with closing(sqlite3.connect(source / "native-peer.sqlite")) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.execute("CREATE TABLE calls(id INTEGER PRIMARY KEY,action,binding)")
                db.execute("CREATE TABLE sessions(operation PRIMARY KEY,observation)")
                db.execute(
                    "INSERT INTO calls(action,binding) VALUES('launch',?)",
                    ('{"revision":1}',),
                )
                db.execute("INSERT INTO sessions VALUES('first','completed')")
                db.commit()
                expected = loss.ledger(source)
                for n, (file, sql) in enumerate(
                    [
                        (
                            "native-peer.sqlite",
                            "INSERT INTO calls(action,binding) SELECT action,binding FROM calls",
                        ),
                        (
                            "native-peer.sqlite",
                            "UPDATE sessions SET observation='cancelled'",
                        ),
                        (
                            "native-peer.sqlite",
                            "UPDATE calls SET binding='other-target'",
                        ),
                        ("host.sqlite", "UPDATE host_state SET generation=2"),
                    ]
                ):
                    clone = source / str(n)
                    clone.mkdir()
                    loss.copy_stores(source, clone)
                    loss.unchanged(expected, clone)
                    with closing(sqlite3.connect(clone / file)) as mutated:
                        mutated.execute(sql)
                        mutated.commit()
                    if n == 0:
                        self.assertEqual(loss.ledger(clone)[1], expected[1])
                    with self.subTest(n=n), self.assertRaises(AssertionError):
                        loss.unchanged(expected, clone)
                loss.unchanged(expected, source)


if __name__ == "__main__":
    unittest.main()
