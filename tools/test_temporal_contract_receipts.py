"""Pure regressions for fail-closed Temporal receipts and history bindings."""

from __future__ import annotations

import copy
import json
import unittest
from pathlib import Path
from typing import Any, ClassVar

from tools.orchestration_candidate import verify_harness
from tools.temporal_contract_receipts import (
    IDENTITY_FIELDS,
    equal_complete_bindings,
    observed_history_binding,
)

ROOT = Path(__file__).resolve().parents[1]
ORIGINAL_RECEIPT = (
    ROOT / "docs/core-temporal-contracts-local-20261209-platform-da937c5.json"
)


class TemporalReceiptValidationTests(unittest.TestCase):
    original: ClassVar[dict[str, Any]]
    core_commit: ClassVar[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.original = json.loads(ORIGINAL_RECEIPT.read_text())
        cls.core_commit = cls.original["core_temporal_contracts"]["core_base_commit"]

    def verify(self, report: dict[str, Any] | None = None) -> None:
        verify_harness(copy.deepcopy(report or self.original), self.core_commit)

    def rejects(self, report: dict[str, Any]) -> None:
        with self.assertRaises(RuntimeError):
            self.verify(report)

    def test_original_offline_four_case_receipt_passes(self) -> None:
        self.verify()

    def test_each_recorded_readback_is_required(self) -> None:
        for check in self.original["checks"]:
            with self.subTest(check=check):
                report = copy.deepcopy(self.original)
                report["checks"].remove(check)
                self.rejects(report)

    def test_effect_counts_and_deadlines_require_integers(self) -> None:
        for name, field, value in (
            ("retry", "launch_count_before_and_after_recovery", True),
            ("retry", "launch_count_after_duplicate_retry", 1.0),
            ("cancellation", "accepted_cancel_effect_count", True),
            ("cancellation", "pre_dispatch_orphan_launches", False),
            ("identity", "deadline_seconds", True),
        ):
            with self.subTest(field=field):
                report = copy.deepcopy(self.original)
                cases = report["core_temporal_contracts"]["cases"]
                next(c for c in cases if c["case"] == name)[field] = value
                self.rejects(report)

    def test_matching_receipts_cannot_substitute_another_execution(self) -> None:
        for change in ("swap", "rename", "rebind", "fresh_admission"):
            with self.subTest(change=change):
                report = copy.deepcopy(self.original)
                receipts = report["core_temporal_contracts"]["cases"]
                cases = {c["case"]: c for c in receipts}
                retry = cases["retry"]
                first = retry["retry_job_id"]
                histories = cases["identity"]["history_bindings"]
                outcomes = cases["replay"]["expected_and_observed_outcomes"]
                second = next(k for k, v in histories.items() if v["revision"] == 2)
                if change == "swap":
                    histories[first], histories[second] = (
                        histories[second],
                        histories[first],
                    )
                elif change == "rename":
                    retry["retry_job_id"] = "job-unrelated"
                    histories["job-unrelated"] = histories.pop(first)
                    outcomes["job-unrelated"] = outcomes.pop(first)
                elif change == "rebind":
                    retry["binding"] = cases["identity"]["binding"] = histories[second]
                else:
                    retry["retry_status"] = "admitted"
                self.rejects(report)

    def test_duplicate_case_is_rejected(self) -> None:
        report = copy.deepcopy(self.original)
        cases = report["core_temporal_contracts"]["cases"]
        cases.append(copy.deepcopy(cases[0]))
        self.rejects(report)

        report = copy.deepcopy(self.original)
        report["core_temporal_contracts"]["cases"].pop()
        self.rejects(report)

    def test_cancellation_requires_ordered_readback_without_a_session(self) -> None:
        for section, field, value in (
            ("before_release", "state", "observed_cancelled"),
            ("before_release", "native_session_id", "invented-session"),
            ("online_reply_after_release", "status", "offline"),
            ("online_reply_after_release", "binding", None),
            ("temporal_history_order", "online_activity_completed_event", 1),
            ("temporal_history_order", "cancel_update_accepted_event", True),
        ):
            with self.subTest(section=section, field=field):
                report = copy.deepcopy(self.original)
                report["race_observations"][section][field] = value
                self.rejects(report)

    def test_replay_ledger_must_account_for_observed_effects(self) -> None:
        for field in ("launch_count", "cancel_count"):
            report = copy.deepcopy(self.original)
            report[field] += 1
            self.rejects(report)
        report = copy.deepcopy(self.original)
        cases = report["core_temporal_contracts"]["cases"]
        replay = next(c for c in cases if c["case"] == "replay")
        replay["peer_event_count_before_replay"] = 0
        replay["peer_event_count_after_replay"] = 0
        self.rejects(report)

    def test_extra_retry_effect_and_failed_teardown_remain_rejected(self) -> None:
        report = copy.deepcopy(self.original)
        retry = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "retry"
        )
        retry["launch_count_after_duplicate_retry"] += 1
        self.rejects(report)

        report = copy.deepcopy(self.original)
        report["core_temporal_contracts"]["cases"][0]["cleanup"] = "failed"
        self.rejects(report)

    def test_missing_or_mismatched_replay_observation_count_is_rejected(self) -> None:
        for field in (
            "peer_event_count_before_replay",
            "peer_event_count_after_replay",
        ):
            with self.subTest(field=field):
                report = copy.deepcopy(self.original)
                replay = next(
                    c
                    for c in report["core_temporal_contracts"]["cases"]
                    if c["case"] == "replay"
                )
                replay.pop(field)
                self.rejects(report)

        report = copy.deepcopy(self.original)
        replay = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "replay"
        )
        replay["peer_event_count_after_replay"] += 1
        self.rejects(report)

        report = copy.deepcopy(self.original)
        replay = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "replay"
        )
        replay["peer_event_count_before_replay"] = True
        self.rejects(report)

    def test_history_keys_must_cover_all_replay_outcomes(self) -> None:
        report = copy.deepcopy(self.original)
        core = report["core_temporal_contracts"]
        identity = next(c for c in core["cases"] if c["case"] == "identity")
        identity["history_bindings"].pop(next(iter(identity["history_bindings"])))
        self.rejects(report)

        report = copy.deepcopy(self.original)
        replay = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "replay"
        )
        replay["expected_and_observed_outcomes"].pop(
            next(iter(replay["expected_and_observed_outcomes"]))
        )
        self.rejects(report)

        report = copy.deepcopy(self.original)
        identity = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "identity"
        )
        histories = identity["history_bindings"]
        first_key = next(iter(histories))
        histories["missing-workflow"] = histories.pop(first_key)
        self.rejects(report)

        report = copy.deepcopy(self.original)
        replay = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "replay"
        )
        identity = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "identity"
        )
        outcomes = replay["expected_and_observed_outcomes"]
        histories = identity["history_bindings"]
        old_key = next(iter(outcomes))
        outcomes["fake-workflow"] = outcomes.pop(old_key)
        histories["fake-workflow"] = histories.pop(old_key)
        self.rejects(report)

    def test_wrong_history_revision_or_operation_is_rejected(self) -> None:
        for field, value in (("revision", 9), ("operation_id", "operation-wrong")):
            with self.subTest(field=field):
                report = copy.deepcopy(self.original)
                identity = next(
                    c
                    for c in report["core_temporal_contracts"]["cases"]
                    if c["case"] == "identity"
                )
                binding = next(iter(identity["history_bindings"].values()))
                binding[field] = value
                self.rejects(report)

    def test_retry_and_identity_bindings_must_be_present_complete_and_equal(
        self,
    ) -> None:
        for case_name in ("retry", "identity"):
            report = copy.deepcopy(self.original)
            case = next(
                c
                for c in report["core_temporal_contracts"]["cases"]
                if c["case"] == case_name
            )
            case.pop("binding")
            self.rejects(report)

        report = copy.deepcopy(self.original)
        identity = next(
            c
            for c in report["core_temporal_contracts"]["cases"]
            if c["case"] == "identity"
        )
        identity["binding"].pop("revision")
        self.rejects(report)

        for field, value in (("revision", 2), ("policy_revision", "policy-2")):
            with self.subTest(field=field):
                report = copy.deepcopy(self.original)
                identity = next(
                    c
                    for c in report["core_temporal_contracts"]["cases"]
                    if c["case"] == "identity"
                )
                identity["binding"][field] = value
                self.rejects(report)

    def test_full_admission_projects_only_identity_and_checks_every_call(self) -> None:
        binding = self.original["core_temporal_contracts"]["cases"][-1]["binding"]
        admission = {
            **binding,
            "version": "runspindle.runtime.v1",
            "delivery_namespace": "synthetic",
            "delivery_id": "delivery-1",
            "predecessor_revision": None,
            "normalized_digest": "a" * 64,
            "grant_ref": "grant-1",
        }
        call = {"action": "observe_host", "admission": admission}
        self.assertEqual(observed_history_binding(admission, [call]), binding)
        for invalid in (
            {"action": "launch"},
            {"admission": admission},
            {"action": "launch", "admission": dict(admission, lease_epoch=2)},
        ):
            with self.assertRaises(ValueError):
                observed_history_binding(admission, [call, invalid])

    def test_observed_history_binding_requires_and_records_all_seven_fields(
        self,
    ) -> None:
        identity = self.original["core_temporal_contracts"]["cases"][-1]
        expected = copy.deepcopy(identity["binding"])
        call = {"action": "observe_host", "admission": copy.deepcopy(expected)}
        self.assertEqual(observed_history_binding(expected, [call]), expected)
        self.assertEqual(
            set(observed_history_binding(expected, [call])), set(IDENTITY_FIELDS)
        )

        for field in ("revision", "policy_revision"):
            with self.subTest(missing=field):
                observed = copy.deepcopy(call)
                observed["admission"].pop(field)
                with self.assertRaises(ValueError):
                    observed_history_binding(expected, [observed])

        for field, value in (("revision", 2), ("policy_revision", "policy-2")):
            with self.subTest(mismatch=field):
                observed = copy.deepcopy(call)
                observed["admission"][field] = value
                with self.assertRaises(ValueError):
                    observed_history_binding(expected, [observed])

    def test_retry_identity_pair_requires_equal_complete_bindings(self) -> None:
        identity = self.original["core_temporal_contracts"]["cases"][-1]
        binding = copy.deepcopy(identity["binding"])
        self.assertEqual(equal_complete_bindings(binding, binding), binding)
        for field in ("revision", "policy_revision"):
            with self.subTest(field=field):
                changed = copy.deepcopy(binding)
                changed[field] = 2 if field == "revision" else "policy-2"
                with self.assertRaises(ValueError):
                    equal_complete_bindings(binding, changed)
        incomplete = copy.deepcopy(binding)
        incomplete.pop("policy_revision")
        with self.assertRaises(ValueError):
            equal_complete_bindings(incomplete, incomplete)


if __name__ == "__main__":
    unittest.main()
