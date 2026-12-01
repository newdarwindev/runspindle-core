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
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import admission_history_loss as loss  # noqa: E402
from tools import test_admission_runtime as harness  # noqa: E402
from tools.history_loss_build import RECORD, HistoryBuild  # noqa: E402
from tools.test_host_runtime import admission  # noqa: E402


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(
        [
            "git",
            "-C",
            str(root),
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        text=True,
    ).strip()


def build_document(
    source: bytes = b"synthetic observer source", helper: bytes = b"synthetic binary"
) -> loss.Json:
    digest = hashlib.sha256(b"locked runtime").hexdigest()
    sources = {"Cargo.lock": digest}
    manifest = dict(
        schema_version=1,
        features="delivery-runtime",
        builder_image_id="sha256:" + digest,
        image_id="sha256:" + digest,
        builder_architecture="linux/x86_64",
        binary_sha256=digest,
        dependency_inventory_sha256=digest,
        cargo_lock_sha256=digest,
        source_hashes=sources,
        source_sha256=hashlib.sha256(
            json.dumps(sources, sort_keys=True).encode()
        ).hexdigest(),
    )
    observer = dict(
        source_sha256=hashlib.sha256(source).hexdigest(),
        binary_sha256=hashlib.sha256(helper).hexdigest(),
        builder_image_id=manifest["builder_image_id"],
        architecture=manifest["builder_architecture"],
    )
    return dict(schema_version=1, runtime=manifest, observer=observer)


class ReviewedBuild(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.record = self.root / RECORD
        self.record.parent.mkdir()
        git(self.root, "init", "-q")
        git(self.root, "commit", "-q", "--allow-empty", "-m", "empty")
        self.raw = (json.dumps(build_document(), indent=2) + "\n").encode()
        # The fixture is not a GitHub job, even if this test itself runs in one.
        self.env = mock.patch.dict("os.environ", {"GITHUB_ACTIONS": "false"})
        self.env.start()
        self.addCleanup(self.env.stop)

    def commit_record(self) -> None:
        git(self.root, "add", "-f", "--", RECORD)
        git(self.root, "commit", "-qm", "review fixture")

    def denied_before_runtime_validation(self) -> None:
        with (
            mock.patch.object(harness, "ROOT", self.root),
            mock.patch.object(harness, "validate") as validate,
        ):
            with self.assertRaises((RuntimeError, ValueError, OSError)):
                harness.run("unused", "unused", "unused", loss_receipts=[])
            validate.assert_not_called()

    def test_untracked_ignored_and_index_only_records_confer_no_binding(self) -> None:
        self.record.write_bytes(self.raw)
        self.denied_before_runtime_validation()
        (self.root / ".git/info/exclude").write_text(RECORD + "\n")
        self.denied_before_runtime_validation()
        git(self.root, "add", "-f", "--", RECORD)
        self.denied_before_runtime_validation()

    def test_exact_blob_bytes_independent_of_worktree_and_head_movement(self) -> None:
        self.record.write_bytes(self.raw)
        self.commit_record()
        record = HistoryBuild.read(self.root)
        self.assertEqual(record.blob, git(self.root, "rev-parse", "HEAD:" + RECORD))
        self.assertEqual(record.commit, git(self.root, "rev-parse", "HEAD"))
        self.assertEqual(record.sha256, hashlib.sha256(self.raw).hexdigest())
        self.assertEqual(record.runtime, build_document()["runtime"])
        self.assertEqual(record.observer, build_document()["observer"])
        self.record.write_bytes(
            self.raw.replace(b"delivery-runtime", b"delivery-runtimE")
        )
        self.denied_before_runtime_validation()
        git(self.root, "update-index", "--assume-unchanged", "--", RECORD)
        self.assertEqual(git(self.root, "status", "--porcelain"), "")
        self.denied_before_runtime_validation()
        self.assertEqual(record.sha256, hashlib.sha256(self.raw).hexdigest())
        git(self.root, "commit", "-q", "--allow-empty", "-m", "moved")
        with self.assertRaisesRegex(RuntimeError, "HEAD changed"):
            record.require_current(self.root)

    def test_committed_symlink_and_tree_rejected(self) -> None:
        (self.root / "outside.json").write_bytes(self.raw)
        self.record.symlink_to("../outside.json")
        self.commit_record()
        self.denied_before_runtime_validation()
        self.record.unlink()
        self.record.mkdir()
        (self.record / "entry").write_bytes(self.raw)
        self.commit_record()
        self.denied_before_runtime_validation()

    def test_malformed_record_and_wrong_github_commit_rejected(self) -> None:
        for raw in (
            b"invalid json",
            b'{"schema_version":1,"schema_version":2}',
            json.dumps(dict(build_document(), observer={})).encode(),
        ):
            self.record.write_bytes(raw)
            self.commit_record()
            self.denied_before_runtime_validation()
        self.record.write_bytes(self.raw)
        self.commit_record()
        with mock.patch.dict(
            "os.environ", {"GITHUB_ACTIONS": "true", "GITHUB_SHA": "0" * 40}
        ):
            self.denied_before_runtime_validation()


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
        workflow, run = "admission-registry", "c0a801fa-1234-4abc-8fab-123456abcdef"
        missing = (
            f"Workflow executionsRow not found.  WorkflowId: {workflow}, RunId: {run}"
        )
        explicit = "rpc error: code = NotFound desc = " + missing

        def cli(msg: str, code: int = 1) -> str:
            return loss.cli_missing(
                subprocess.CompletedProcess(["temporal"], code, "", msg), workflow, run
            )

        self.assertEqual(cli(explicit), explicit)

        def failure(message: str) -> str:
            raise RuntimeError(message)

        tonic = (
            "client failed with exit 1: Error: code: 'Some requested entity was not found', message: "
            + missing
        )
        self.assertEqual(
            loss.core_missing(lambda: failure(tonic), workflow, run), tonic
        )
        with self.assertRaises(AssertionError):
            loss.core_missing(lambda: {"status": "denied"}, workflow, run)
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
                    cli(msg)
        for code, msg in [
            (0, explicit),
            (1, missing),
            (1, "update not found"),
            (1, "context deadline exceeded"),
            (1, "rpc error: code = Unavailable: " + missing),
            (1, "No such container"),
            (1, "code = NotFound: Workflow execution not found"),
        ]:
            with self.subTest(msg=msg), self.assertRaises(AssertionError):
                cli(msg, code)

    def test_statusless_cli_needs_independent_typed_workflow_not_found(self) -> None:
        workflow, run = "admission-registry", "c0a801fa-1234-4abc-8fab-123456abcdef"
        message = "Workflow execution not found"
        typed: loss.Json = {
            "workflow_id": workflow,
            "run_id": run,
            "namespace": "default",
            "grpc_status": 5,
            "observation": {"message": message},
        }

        def cli(text: str, rpc: loss.Json) -> str:
            return loss.cli_missing(
                subprocess.CompletedProcess(["temporal"], 1, "", text),
                workflow,
                run,
                rpc,
            )

        self.assertEqual(cli(message, typed), message)
        for code in (0, 1, 3, 7, 9, 13, 16, False, "5"):
            with self.subTest(code=code), self.assertRaises(AssertionError):
                cli(message, dict(typed, grpc_status=code))
        with self.assertRaises(AssertionError):
            cli(message, dict(typed, observation={"message": "update not found"}))
        for suffix in (
            "; caused by code: Internal",
            "; grpc-status=7",
            "; status: OK",
            "; code: ?",
        ):
            with self.subTest(suffix=suffix), self.assertRaises(AssertionError):
                cli(message + suffix, typed)

    def test_cli_typed_and_core_error_details_must_match_the_requested_execution(
        self,
    ) -> None:
        workflow = "admission-registry"
        run = "c0a801fa-1234-4abc-8fab-123456abcdef"
        replacement = "8794bfcd-1901-47c9-8b42-5633130ead24"
        generic = "workflow execution not found"
        typed: loss.Json = {
            "method": "show",
            "namespace": "default",
            "workflow_id": workflow,
            "run_id": run,
            "grpc_status": 5,
            "observation": {"message": generic},
        }

        def cli(message: str, rpc: loss.Json) -> str:
            return loss.cli_missing(
                subprocess.CompletedProcess(["temporal"], 1, "", message),
                workflow,
                run,
                rpc,
            )

        def core(message: str) -> str:
            def command() -> None:
                raise RuntimeError(
                    "client failed with exit 1: code: NotFound, message: " + message
                )

            return loss.core_missing(command, workflow, run, typed)

        for message in (
            generic,
            f"Workflow execution with RunId {run} not found",
            f'Workflow execution with RunId "{run}" not found',
            f"{generic}; workflow execution ID: {workflow}, run ID: {run}.",
            f"Workflow executionsRow not found. WorkflowId: {workflow}, RunId: {run}",
            f'{generic} for workflow ID "{workflow}" and run ID "{run}"',
        ):
            with self.subTest(valid=message):
                self.assertEqual(
                    cli(message, dict(typed, observation={"message": message})), message
                )
                self.assertIn(message, core(message))
        for message in (
            f"Workflow execution with RunId {replacement} not found",
            f"{generic}; workflow execution ID: other-workflow",
            f"Workflow executionsRow not found. WorkflowId: other-workflow, RunId: {replacement}",
            f"Workflow executionsRow not found. WorkflowId: {workflow}, RunId: {replacement}",
            f"Workflow executionsRow not found. WorkflowId: other-workflow, RunId: {run}",
            f'{generic} for workflow ID "{workflow}" and run ID "{replacement}"',
            generic + r"; details: {\"workflow_id\":\"other-workflow\"}",
            f"{generic}; RunId: {run}; nested RunId: {replacement}",
            generic + "; RunId:",
        ):
            with self.subTest(cli=message), self.assertRaises(AssertionError):
                cli(message, typed)
            with self.subTest(typed=message), self.assertRaises(AssertionError):
                cli(generic, dict(typed, observation={"message": message}))
            with self.subTest(core=message), self.assertRaises(AssertionError):
                core(message)
        for different in (
            dict(typed, workflow_id="other-workflow"),
            dict(typed, run_id=replacement),
            dict(typed, namespace="other"),
        ):
            with self.subTest(envelope=different), self.assertRaises(AssertionError):
                cli(generic, different)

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
            approved = build_document(source.read_bytes(), helper.read_bytes())
            evidence.write_text(json.dumps(approved))
            git(root, "init", "-q")
            git(root, "add", "--", RECORD)
            git(root, "commit", "-qm", "review fixture")
            with mock.patch.dict("os.environ", {"GITHUB_ACTIONS": "false"}):
                record = HistoryBuild.read(root)
            observer = approved["observer"]
            mount, identity = loss.verified_observer(
                root, root / "prepared", root / "mounted", record
            )
            self.assertTrue(mount["read_only"])
            self.assertEqual(identity, observer)
            self.assertEqual(Path(mount["source"]).read_bytes(), helper.read_bytes())
            helper.write_bytes(b"replaced")
            (root / "second").mkdir()
            with self.assertRaises(AssertionError):
                loss.verified_observer(root, root / "prepared", root / "second", record)
            source.write_bytes(b"altered")
            with self.assertRaises(AssertionError):
                loss.verified_observer(root, root / "prepared", root / "second", record)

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
