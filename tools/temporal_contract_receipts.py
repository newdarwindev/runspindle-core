"""Pure validation helpers for observed Temporal contract receipts."""

from __future__ import annotations

from typing import Any

IDENTITY_FIELDS = (
    "task_id",
    "revision",
    "operation_id",
    "policy_revision",
    "host_id",
    "workspace_id",
    "lease_epoch",
)


def complete_binding(value: Any) -> bool:
    if not isinstance(value, dict) or set(value) != set(IDENTITY_FIELDS):
        return False
    return (
        isinstance(value["task_id"], str)
        and bool(value["task_id"])
        and type(value["revision"]) is int
        and value["revision"] > 0
        and isinstance(value["operation_id"], str)
        and bool(value["operation_id"])
        and isinstance(value["policy_revision"], str)
        and bool(value["policy_revision"])
        and isinstance(value["host_id"], str)
        and bool(value["host_id"])
        and isinstance(value["workspace_id"], str)
        and bool(value["workspace_id"])
        and type(value["lease_epoch"]) is int
        and value["lease_epoch"] > 0
    )


def observed_history_binding(
    expected_admission: dict[str, Any], activity_calls: list[dict[str, Any]]
) -> dict[str, Any]:
    """Require every effect-port history input to carry the exact seven-field binding."""
    # Runtime v1 flattens Binding into Admission alongside delivery and grant fields.
    expected = {field: expected_admission.get(field) for field in IDENTITY_FIELDS}
    if not complete_binding(expected):
        raise ValueError("expected execution identity binding is incomplete")
    if not activity_calls:
        raise ValueError("history has no effect-port activity inputs")

    observed: list[dict[str, Any]] = []
    for call in activity_calls:
        if not isinstance(call, dict) or not call.get("action"):
            raise ValueError("history activity input has no port action")
        admission = call.get("admission")
        if not isinstance(admission, dict):
            raise ValueError("history activity input has no admission binding")
        binding = {field: admission.get(field) for field in IDENTITY_FIELDS}
        if not complete_binding(binding):
            raise ValueError("observed history execution identity is incomplete")
        if binding != expected:
            raise ValueError(
                "observed history execution identity differs from admission"
            )
        observed.append(binding)
    if any(binding != observed[0] for binding in observed[1:]):
        raise ValueError("effect-port history inputs disagree on execution identity")
    return observed[0]


def equal_complete_bindings(left: Any, right: Any) -> dict[str, Any]:
    if not complete_binding(left) or not complete_binding(right):
        raise ValueError("retry/identity execution binding is missing or incomplete")
    if left != right:
        raise ValueError("retry and identity execution bindings differ")
    return dict(left)
