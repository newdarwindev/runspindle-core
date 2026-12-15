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

    def test_duplicate_case_is_rejected(self) -> None:
        report = copy.deepcopy(self.original)
        cases = report["core_temporal_contracts"]["cases"]
        cases.append(copy.deepcopy(cases[0]))
        self.rejects(report)

        report = copy.deepcopy(self.original)
        report["core_temporal_contracts"]["cases"].pop()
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
