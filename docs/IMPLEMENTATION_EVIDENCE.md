Current extension: the optional bounded Temporal runtime is documented in
[TEMPORAL_RUNTIME.md](TEMPORAL_RUNTIME.md), [runtime-tests.json](runtime-tests.json)
and [runtime-build.json](runtime-build.json). The records below retain the exact
historical process-local model scope; they are not the current durable-lane report.

## Core Temporal retry, cancellation, replay and identity (2026-12-09)

The four focused contract receipts are recorded in
[core-temporal-contracts-local-20261209.json](core-temporal-contracts-local-20261209.json)
and rerun against the refreshed Platform main in
[core-temporal-contracts-local-20261209-platform-da937c5.json](core-temporal-contracts-local-20261209-platform-da937c5.json).
They were executed against Core base `8fd353625fb7724ae0aadd4b6ff16a36b4b3c898`
with the working-file hashes recorded in the receipt, real SDK/Temporal workflows,
and scoped synthetic peer effects. Retry reconciliation plus duplicate delivery
kept the launch count at one; cancellation left zero pre-dispatch launches; replay
left the independent ledger at 33 events; and execution identity stayed bound
across worker recovery and history replay. All four cases report bounded deadlines
and verified lane teardown. The rerun used Platform
`da937c5b08ac8c310d226b432c5c46f673699739`; its consumed `temporal_lane.py` hash
matches the earlier run.

This is local isolated-integration evidence. `live_acceptance` remains `not_run`;
it does not replace the required Core CI run or the separate orchestration acceptance.

The local orchestration workflow candidate is
[`.github/workflows/orchestration-test.yml`](../.github/workflows/orchestration-test.yml).
It keeps the existing isolated x64 `strix` labels and 10-minute limit, checks out
the exact Platform revision above, verifies the pinned prepared artifacts and
x64 builder archive, then invokes the four-contract harness once. Its entrypoint
rejects missing case, readback, identity or teardown receipts. Positive and
negative offline controls passed locally. The workflow remains un dispatched;
this candidate is not orchestration acceptance evidence.

### PR 95 integration check, 2026-12-25

The local working tree combined head `e0bbf790310b26159a052e871b0046fca1d210b9`
with main `0dc5c5027f6944c9e8b24903c6b02937660c8d4d` and the receipt fixes.
Component discovery now runs the offline Temporal suites. Synthetic regressions
exercise full admissions, swapped workflow histories, cancellation order, all 21
required readbacks and ambiguous cleanup failures. Normal and optimized Python
each passed 224 tests and skipped three opt-in tests for the native namespace,
Browser and Tether. Scaffold, shared fixtures, repository hygiene and pinned
static checks passed with zero new diagnostics.

The [head mutation job](https://github.com/newdarwindev/runspindle-core/actions/runs/49623267786/job/152824066355)
reported an unclassified outbox checker exit. The [main job](https://github.com/newdarwindev/runspindle-core/actions/runs/50560786156/job/156010638673)
passed with separate output streams. Synthetic checker tests exercised all eight
cases with mocked Cargo results. The original cause remains unknown. The host
Cargo launcher could not verify the builds mount UUID, so Rust and actual
mutants remain unverified on the combined source.

Both December 9 receipts predate changes to `Cargo.toml`, `src/durable.rs` and
`src/lib.rs` and omit `src/candidate_approval.rs`. The pinned prepared runtime
cannot qualify this source. A fresh reviewed build and matching pins are needed
before isolated orchestration and teardown can be verified. The local no-rebuild
mode still requires its approved single parent. No Temporal or live run occurred.

# Core contract candidate: implementation evidence

Prepared 2026-11-13 for independent review. This is an original dependency-free
implementation proposal, not a port of legacy executable code or a production release.

## Exact base and scope

- Composition base: `d3a828be44294ec20fe951963e0bbc7482a988df`.
- Core base: `0bf9b5e4d0f88181d6f8156231c3578512cb84f3`.
- Changed implementation: `src/identity.rs`, `src/artifact.rs`, `src/lib.rs`.
- Synthetic fixtures: `tests/contracts.rs` plus the activation test in `src/lib.rs`.
- Proposed behavior and trust boundaries: `specs/contracts.md`.
- Metadata, README, specification index and structural checker reflect the
  partial contract candidate. The existing local-only Rust CI workflow is now
  configured for structural checking, formatting, offline synthetic tests and
  offline clippy. No toolchain installation, dependency or product gate was added.

`artifact.rs` models produced/validated/accepted/delivered with externally supplied
evidence tied to exact identity, policy and digest. Its single-target delivery
model preserves pending/uncertain outcomes and rejects conflicting replays.
`identity.rs` distinguishes transport duplication, known revisions, new revisions
and explicit new intents; it compares host/workspace pins without fallback.

## Executed local component checks

The final Rust sources and Cargo manifest match the `final_code_sha256` entries in
[local-contract-tests.json](local-contract-tests.json). An independent local
Linux x86_64 execution used Rust/Cargo 1.94.1, rustfmt 1.8.0-stable and Clippy
0.1.94. No dependencies or toolchains were installed.

- Initial formatting check failed. The disposable test copy was formatted with
  `cargo fmt --all`; only three Rust source/test files changed formatting.
- Final `cargo fmt --all -- --check`: passed.
- Final `cargo test --offline --all-targets`: **17 passed, 0 failed** (one
  activation test and 16 synthetic contract tests).
- Final `cargo clippy --offline --all-targets -- -D warnings`: passed.
- Structural check passed. The unchanged operational acceptance gate returned
  `blocked` and exit 78, an expected negative control, not integration acceptance.

The receipt retains initial and final source hashes, commands, exit codes and
counts. Its code inputs are byte-identical to this candidate. Later documentation,
metadata and workflow configuration are separately reviewed, not claimed to have
been executed as GitHub CI by the local test run.

Earlier [preparation-receipt.json](preparation-receipt.json) records the original
pre-format source snapshot's structural checks in an environment without Rust.
It is historical preparation evidence; the local test receipt above supplies the
actual Rust execution evidence.

The suite covers exact digest/task/revision/artifact/policy mismatches, stale
validation and acceptance references, illegal transitions, delivery before
acceptance, duplicate/conflicting delivery and receipt identities, uncertain
reconciliation, namespace isolation, payload/policy/host reuse conflicts, and
wrong/offline/unknown host observations.

`rust-ci.yml` is configured to run structure, fmt, offline tests and offline
clippy on a pre-provisioned isolated local runner. A missing toolchain fails the
job; no installation, skip or cloud fallback is present. **No GitHub CI execution,
qualified runner, integration, dev/production deploy or live acceptance is proved
by these local component results.**

## Remaining gaps and promotion gates

1. Preserve independent review and exact local test evidence when this slice
   changes. Qualify local runner isolation and verify actual GitHub CI outcomes.
2. Agreement on the proposed types, authoritative ID assignment, revision
   supersession and destination authorization. No protocol compatibility is claimed.
3. Trusted content hashing, validation, actor/policy/approval evidence and provider
   receipt verification. Typed values do not manufacture any of these guarantees.
4. Durable uniqueness, atomic outbox persistence and writer fencing; concurrency;
   restart recovery; uncertain effect readback and explicit no-effect reconciliation
   before safe retry. `Artifact` is cloneable: separate clones/objects can each
   return `Started`, so the reservation is per object, never globally exactly-once.
5. Native session/lease binding, host discovery and offline queue, Temporal,
   browser/credential integration and the other component adapters. `HostObservation`
   has no timestamp, freshness limit or version evidence; an old online observation
   can still compare as eligible. Freshness and fencing remain unresolved.
6. Bounded ledger retention, replay expiry and scalable admission: `AdmissionLedger`
   retains all admitted events/revisions, and known-task detection scans keys
   linearly. No production resource or throughput guarantee is supported.
7. Isolated integration, package/distribution, dev and production rollout,
   health/readback and rollback evidence on authorized targets.

`activate()` still returns `ReadinessError::NotImplemented`. The operational
acceptance gate is unchanged and exits 78. This candidate does not unblock product
acceptance, production activation, old-repository archival or credential use.


## Additional isolation coverage (2026-11-13)

The existing implementation and 17 tests above remain unchanged. The new
[isolation coverage and seam plan](ISOLATION_TEST_PLAN.md) inventories those tests,
adds three deterministic model tests (including 97,655 action-prefix checks), and
specifies concrete unimplemented adapter prerequisites for core issues #1–5.
[local-isolation-tests.json](local-isolation-tests.json) records this extension's
exact input hashes, source base, toolchain and executed local checks. All 20 tests
passed; three deliberately broken model copies were detected by named assertion
failures. The first new-test lint run found a needless range loop; the iterator
fix passed final Clippy. Existing historical receipts are preserved.

This extension changes no production model, agreed schema, CI workflow or
operational gate. Shared-fixture adoption and all real adapter/store/Temporal
suites remain blocked/not run; issue #1 is not complete. The local macOS result
is separate from the earlier Linux result and does not qualify a native session,
a runner, a deployed system or cross-process durability.


## Pinned synthetic fixture consumer (2026-11-13)

A later [core fixture subset](SHARED_FIXTURES.md) pins composition source commit
`e8cd5779968fede213443db13a591c992cd0e183`, its original manifest and deterministic
core export. The offline checker verifies hashes before executing byte-preserved
fixture code and exercises three golden observations plus nine negative vectors.
Eleven Python tests cover consumer isolation, pin/inventory tampering, receipt and
identity rejection, socket denial and deliberate validator permissiveness.
[shared-fixture-tests.json](shared-fixture-tests.json) records exact local inputs
and outcomes. Existing Rust model source/workflows/gates are unchanged.

This is Python fixture consumer conformance, not Rust/runtime adapter mapping,
authenticated authority, durable recovery or upstream qualification. Core #1 and
its actual adapter work remain open; operational acceptance continues to fail closed.

## 2026-11-14 prepared builder interface candidate

The `ci/campaign-arch-builders-20261114` branch changes the prepared-toolchain interface for the approved x64 CI campaign. `temporal/toolchain.json` now holds distinct ARM64 and x64 builder pins. The existing ARM builder ID and tool hashes are preserved. The x64 Docker-loaded builder ID is `sha256:9045681d1e2443e55bffe0c86dd93ee262157ea807fbf55c4e58e82699c9a53e`; its staged archive is pinned by platform image manifest digest `9e872bae015df2787ef50be0a1fcd5d96b0f3f2a2f5b11414ef388f1dd61527c`.

The selector checks the Docker engine target and exact image ID and architecture. Missing pins, unsupported engines, and wrong-architecture images fail closed. The runtime preparation and offline Rust/mutation entrypoints use the selected native builder. `python3 -m unittest tools/test_prepared_builder.py -q` passed 3 tests; `python3 -m compileall -q tools` and `python3 tools/check_scaffold.py` passed locally. This is source-level/component evidence only. A clean-source x64 Temporal/SQLite build and twice-run qualification, complete mutation inventory, GitHub CI, independent review, and integration acceptance remain pending. Historical ARM records in `docs/runtime-build.json` and `docs/runtime-tests.json` have not been reinterpreted as x64 evidence.

The 2026-11-13 runtime check passed. Its [receipt](runtime-tests.json) records `37e0594269e52446d66b565adbbad0663394aa9d` as `core_base`. That revision lacks three of the eight recorded files and differs on three others. Its direct child `d50e219c8df21b06bfdc2eba75e6a58ed9b4596e` matches all eight SHA-256 values. The receipt leaves the exact checkout during the run unknown.

At the original comparison revision `8fd353625fb7724ae0aadd4b6ff16a36b4b3c898` and at the newer base `be70a0bbdfa698084b0ea9d0dc6d01db484dee90`, the recorded hashes differ for `Cargo.lock`, `Cargo.toml`, `src/bin/temporal-runtime.rs`, `src/lib.rs`, `src/runtime.rs` and `temporal/toolchain.json`. Neither comparison establishes replay results. At current main `3d3cdf0c07593da1235b7a721b431bba4fc76a1e`, 6 of the eight recorded source hashes differ: `Cargo.lock`, `Cargo.toml`, `src/bin/temporal-runtime.rs`, `src/lib.rs`, `src/runtime.rs`, `temporal/toolchain.json`. This is a byte-level comparison, not a replay run. `STATUS.json` records this latest comparison.
