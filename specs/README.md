# core specification

Status: bounded Temporal development implementation; integrated/live acceptance not verified.

An isolated [contract-model proposal](contracts.md) now has a dependency-free
implementation candidate and synthetic tests. This is not a public wire protocol.
See [implementation evidence](../docs/IMPLEMENTATION_EVIDENCE.md) for checks actually
run and the remaining gaps.

## Responsibility

Rust coordination, Temporal integration, task identity and receipts.

## Shared identifiers

Correlate task, intent revision, selected host, native session, browser instance, lease epoch, trace/span, artifact digest and Slack destination without placing credentials or raw private content in public receipts.

## Required behavior

Preserve explicit authority and unknown outcomes. Distinguish request admission, execution, validation, acceptance and delivery. Exact state transitions belong in component-specific specs added beside this file.

## Acceptance

1. Unit/contract tests with synthetic data.
2. Isolated integration tests against pinned upstream dependencies.
3. Bounded live acceptance in an authorized target.
4. Failure, restart, uncertain-effect reconciliation and rollback evidence.

The bounded real SDK/Temporal lane now separately exercises development persistence,
fresh-process recovery and same-version history replay; see [runtime mapping](runtime.md).
Native/browser/provider/delivery integration, live acceptance and production rollback remain blocked.
The synthetic component test status is recorded separately in the evidence document.

## Engineering direction

[Desired intent](desired-intent.md) connects this component to scoped access,
managed sessions, explicit human exceptions and evaluated maintained workflows.
It adds design and verification obligations without changing runtime schemas,
existing acceptance results or operational permissions.

The separate [host library mapping](host-runtime.md) describes H02, its explicit
integration version and retained native/live blockers.

The [durable artifact store](durable-artifacts.md) adds immutable byte storage,
validation and default-deny authorized acceptance. Delivery and live gates remain separate.

The [durable delivery mapping](durable-delivery.md) adds a single-send outbox and
real Temporal H07 workflow with a scripted destination ledger. Actual Tether and
full-system/live acceptance remain blocked.

[Verified authority v1](verified-authority-v1.md) adds a separate optional offline
Ed25519 admission lane and four explicit envelope mappings. It preserves the
historical development workflows and their separate evidence boundaries.

Bounded unqualified core17 candidate: [authorized outbox conflict resolution](../docs/OUTBOX_RESOLUTION.md). Rust/native checks remain pending.

Bounded unqualified Core #18 candidate: [authenticated artifact evidence](../docs/AUTHENTICATED_ARTIFACTS.md). This separate opt-in path preserves existing references and envelope v1; Rust/native checks remain pending.

Bounded unqualified Core #19 candidate: [fail-closed store reopening](../docs/STORE_SCHEMA_RECOVERY.md). Required schema validation and atomic outbox v2 migration are authored; Rust/native checks remain pending.

[Scoped authority candidate](scoped-authority-v2.md) adds a separately versioned exact-destination admission and Outbox authority adapter. Component tests are distinct from blocked prepared-image/Temporal qualification; Core #16 remains open.

Opt-in Core H11 component candidate: [exact candidate approval v1](candidate-approval-v1.md), with [component mapping and limits](../docs/CANDIDATE_APPROVAL.md). Synthetic component tests pass; no production trust source, serving activation, or Core/Refinery joint qualification is claimed. Issue #157 remains open.

[Passive control readback](passive-control-readback.md) exposes scoped,
historical control-head metadata for an independently admitted selection.
