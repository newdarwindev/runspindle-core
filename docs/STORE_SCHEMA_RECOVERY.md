# Fail-closed store reopening

## Refused writes on an intact local filesystem

The Unix regression opens the actual Core artifact and outbox entrypoints in a
fresh process against a disposable SQLite database. A 1 KiB `RLIMIT_FSIZE`
applies only to that process. A probe first observes `EFBIG` when writing at
offset 1024. The parent holds the initialized WAL and shared memory open so the
child reaches the transaction against an existing store. Its failed artifact
insert and outbox update must return a SQLite write-error or disk-full code.
The test owns every modified path and bounds child execution to 15 seconds.

| State before the failed write | Independent observations after the fault and recovery |
| --- | --- |
| Accepted artifact, no delivery | Only the original artifact identity and bytes remain. Neither reservation table has a row. The limited worker makes zero transport calls. A fresh unrestricted worker sends once and verifies the receipt. |
| Original send committed at the synthetic destination, acknowledgement lost | The limited worker reads the exact receipt once and makes zero sends. After it fails to persist settlement, direct SQL finds the matching reservation and journal still Unknown. Another fresh worker verifies the same receipt and bytes. The destination contains one delivery. |

The observer records attempted calls outside Core and reads the separate
destination ledger. Both databases use invented identities and content. The
parent also checks SQLite integrity after each fault. The outbox mutation suite
drops the settlement commit error and requires the named test to reject its
false delivery result.

With the locked dependencies, Rust 1.94.1, protoc 3.21.12 and Python 3
available, run the regression from the repository root.

```sh
cargo test --locked --offline --features delivery-runtime --test outbox refused_wal_write_preserves_reservation_and_delivery_across_reopen -- --exact --nocapture
```

A macOS 27.2 arm64 APFS run observed `SQLITE_IOERR_WRITE` (778) at both
write boundaries. This qualifies a kernel-enforced per-process limit. Disk
exhaustion, storage-device errors, interrupted sync, physical power loss,
unrecoverable loss of every file, and Temporal history loss remain unqualified.

## Complete store unavailable with a surviving delivery request

Core can bootstrap a new database when the main file and every sidecar are
absent. A surviving delivery request still needs exact accepted bytes in the
current store. The Unix regression commits a reservation, observes the original
synthetic delivery and stops its worker before acknowledgement. It parks the
original main, populated WAL and shared memory in the test directory. A fresh
worker bootstraps the now-empty path. A second worker reopens it. Both reject
the original caller's request because its acceptance is missing.

After each attempt, independent SQL checks all six artifact, acceptance and
delivery tables are empty. The destination still holds its original receipt
and bytes, with one send and zero lookups. Restoring the complete original
file set lets a fresh worker reconcile that exact receipt with one lookup.
A mutation that moves the acceptance check past reservation leaves an unexpected
outbox row and fails the independent SQL assertion.

```sh
cargo test --locked --offline --features delivery-runtime --test outbox missing_whole_store_rejects_old_request_without_reserving_or_resending -- --exact
```

The contract covers replay of the surviving request alone. A new empty database
has no history that distinguishes a lost store from first use. Detecting prior
occupancy, recovering without the original files, and handling separately
re-created acceptances require additional independently retained evidence.

## Main database missing with surviving SQLite sidecars

Core's artifact and outbox stores check for a surviving WAL, shared-memory
file, or rollback journal before opening a missing or zero-byte main database.
An existing symbolic link resolves to its target for this check. If a sidecar
survives, Core leaves the files untouched and denies the open. Restore the
original database and its matching sidecars through the component owner's
recovery process before restarting. The check assumes a component-owned
directory without concurrent file replacement.

The Unix outbox regression commits a reservation, observes one synthetic
delivery in an independent SQLite ledger, and exits the delivery process before
it can close the Core database. It then moves the main file aside and tests both
an absent file and a zero-byte replacement. A fresh Core process denies the
open, preserves both sidecars byte for byte, and makes no destination calls.
After restoring the original main file, another process recovers the exact
reservation and reconciles the one delivery through readback. The artifact
suite also covers isolated sidecars and a zero-byte symlink target.

```
python3 tools/offline_rust.py test --features delivery-runtime --test outbox
python3 tools/offline_rust.py test --features artifact-store --test durable_artifacts
```

These cases exercise file displacement and process exit on a local filesystem.
Power loss, storage-device failure, and reconstructing an irretrievable store
remain unqualified. Removing a surviving sidecar is outside the procedure.

## Reservation row recovery in outbox v3

The outbox stores a separate immutable operation and request record in the same
transaction as each new reservation, before calling transport. Reopening checks
that every reservation and journal row has an exact counterpart. Each operation
read checks both copies in one SQLite snapshot. Retained audit evidence also
blocks treating that operation as new when both rows are absent.

Valid v1 and v2 stores upgrade inside one write transaction. The upgrade
preserves the existing journal and audit rows, creates reservation records for
surviving operations, and advances the marker to v3. An orphan audit record,
partial reservation schema or failed write blocks the upgrade. Older outbox
executables need the pre-upgrade store format. Loss of every record for an
operation, including the reservation, journal and any audit evidence, remains
undetectable by this check. Both copies are in the same database file.

Development checks on base `7f9676a95004039dfaea4c1bdc667fb386ad5e12` used
Python 3.13.18 and SQLite 3.54.1. Executing the SQL from the source against a
temporary file verified v2 backfill, rollback, reopen, and the mismatch after
deleting a journal row. The scaffold, formatting and mutation anchors passed.
The approved offline Rust test wrapper could not connect to the local Docker
daemon. The fresh-process Rust regressions and mutation await isolated CI.

```
python3 tools/offline_rust.py test --features delivery-runtime --test outbox
python3 tools/check_outbox_mutations.py
```

## Earlier v2 schema work

Bounded Core issue #19 work, based on main
`263a00442f10096ae691be9b479f59a90e53d1ca`. This does not complete #19, its
admission-store scope, or parent #1. Rust compilation, behavioral tests and
mutation execution are not run in this workspace: the approved Docker runtime
boundary remains inaccessible. Source/static results are separate below.

## Invariant and change

Previously `Outbox::open` could recreate a missing `outbox` table even when
`outbox_schema` still identified an existing journal. Accepted bytes could then be
sent again under a newly created reservation. The candidate fails reopening
instead of treating missing durable identity as a first operation.

`Store::open` requires the existing Core-authored v1 artifact tables and retention
triggers under an immediate transaction. `Outbox::open` requires its version
marker, operation table and binding/retention triggers. Required object types,
column/constraint declarations and trigger bodies must match the known layout.
Runs of SQL whitespace outside quoted literals collapse to one separator; keyword
case outside literals is normalized. Token boundaries and quoted contents remain
intact. Equivalent layouts with different punctuation spacing are conservatively
rejected rather than inferred to be compatible. Unrelated
objects are not removed or prohibited. This is not a generic SQLite schema
compatibility or repair engine; changed layouts need an explicit migration.

The Core artifact `user_version` stays 1. The independent outbox version becomes
2 in this historical change to record that the additive evidence schema committed. Valid v1 stores with no
evidence schema acquire it atomically; valid v1 stores already carrying complete
evidence retain it. Both preserve reservations, receipts, generations, conflict
flags, bindings and accepted bytes. A partial audit schema is rejected. v2 must
retain all required evidence objects; reopening never recreates them. A missing
version marker with surviving outbox objects is rejected. Unknown versions or a
missing marker row do not acquire a new identity.

DDL and the v1-to-v2 marker update share one immediate SQLite transaction. A
failed version update rolls back new evidence objects. Concurrent reopeners
serialize and reread the version under the lock. A successfully upgraded v2
store is intentionally not readable by older v1-only Outbox binaries. Rollback
means failed migration leaves v1 intact, not downgrading a committed v2 store.
No row deletion, pruning, backups, live repair, resend permission or operational
activation is added.

## Authored checks, not execution evidence

- A fresh process reopening a journal with its operation table removed is blocked.
  A separate peer SQLite ledger independently counts sends and lookups, including
  attempted duplicate sends rejected by the peer. Accepted bytes survive.
- Two fresh processes migrate the independently authored legacy v1 fixture while
  retaining the exact reservation. Reconciliation observes one existing effect
  rather than sending again.
- A synthetic trigger aborts migration after evidence DDL and before the version
  write. Independent SQL checks observe no new schema objects, unchanged v1 and
  retained operation identity; a fresh-process retry upgrades after removing the
  fault. This is transaction rollback, not a power-loss or SIGKILL claim.
- Valid SQLite `TEXT PRIMARYKEY` and `TEXTPRIMARYKEY` declared-type fixtures
  independently allow duplicate artifact identities and outbox operations and
  report no primary key through `pragma_table_info`. Reopening must reject these
  layouts without touching duplicate rows or reaching transport. A deliberate
  separator-removal mutation must fail the artifact regression.
- Missing/no-op retention triggers, missing tables/marker rows, unknown versions,
  changed table shapes, partial evidence and non-SQLite file bytes reject. Existing
  v1 evidence is preserved. Subprocess waits are bounded and killed/reaped on
  failure; temporary stores use RAII cleanup.
- The deliberate `missing-journal-recreated` mutation replaces the required
  journal-schema check with CREATE IF NOT EXISTS. The no-resend test must detect
  the second send attempt. Compilation failure never counts as mutation detection.

On the already-approved isolated runner, the bounded commands are:

```
cargo fmt --all -- --check
python3 tools/check_scaffold.py
python3 tools/offline_rust.py test --features artifact-store --test durable_artifacts
python3 tools/offline_rust.py test --features delivery-runtime --test outbox
python3 tools/offline_rust.py clippy --features delivery-runtime
python3 tools/check_outbox_mutations.py
python3 tools/check_artifact_mutations.py
python3 tools/validate.py
```

The offline Rust wrapper uses the existing architecture-specific builder IDs and
network-disabled container policy in `temporal/toolchain.json`. Do not run a native
fallback or acquire another runtime to evade an unavailable approved boundary.
Exact source-input digests and stage status are in `store-schema-recovery.json`.

## Supported assumptions and remaining gaps

The existing storage assumption is component-owned SQLite with local filesystem
locking, FULL synchronous WAL and intact journal/sidecar semantics. The candidate
adds no evidence qualifying any filesystem or power-loss behavior. Filesystems
that do not honor SQLite locking/sync requirements remain unsupported/unqualified.

The process is not protected from a concurrent hostile database writer. Complete
loss of every outbox object and its marker is indistinguishable from an
artifact-only store; v1 absence of the entire audit schema is indistinguishable
from the historical pre-audit layout. Neither condition establishes full recovery
or evidence completeness. Logical row corruption, admission/Temporal history
recovery, storage-device faults, upgrade compatibility beyond these layouts,
authenticated Tether transport and production/native/live acceptance remain
separate open work. No detected corruption is interpreted as permission to resend.

## Retained validation read invariant

Accepted-byte reads additionally require the exact retained validation and the
matching artifact identity on both validation and acceptance rows, in one SQLite
read snapshot. Missing/malformed/changed validation or either misbound artifact
link blocks byte release without repair. A bounded fresh-process regression
injects these five logical corruptions behind restored schema triggers; a
separate outbox regression independently observes zero send/lookup calls when
validation is missing. The controlled injector disables foreign keys for invalid
links; this is not a supported application write or filesystem fault simulation.
Generic acceptance remains distinct from cryptographic/current-authority checks.
This does not complete admission-store, filesystem or power-loss qualification.

## File-backed artifact and outbox storage

`Store::open` and the outbox constructors that use it require an ordinary
filesystem path. An empty name, the raw `:memory:` token and raw `file:` SQLite
URIs are rejected before SQLite opens anything. To use a literal Unix filename
such as `file:example`, supply a directory-qualified path such as
`./file:example`. The constructor disables URI mode and requires SQLite to
confirm WAL before it admits a store.

The offline artifact and outbox tests verify that a rejected URI creates no
database, that file-backed artifacts reopen with the same bytes and WAL mode,
and that reopening a reserved outbox by its ordinary path reconciles with
one send and one lookup in an independent synthetic SQLite peer. The check
requires an ordinary path and confirmed journal mode. Power-loss behavior,
storage replacement and filesystem durability are separate qualifications.

Local macOS arm64 component tests on base
`7f9676a95004039dfaea4c1bdc667fb386ad5e12` used Rust 1.94.1 and the
[upstream protoc 3.21.12 release](https://github.com/protocolbuffers/protobuf/releases/tag/v21.12).
The macOS ARM64 archive SHA-256 was
`96839af0caed64352442fc8236f4bdf7c1cd6efcfaa98fa5db37307a73fc7c70`.
The pinned Linux builder needs a running Docker daemon and remains a separate
validation gate.

```sh
cargo test --locked --offline --features authenticated-artifacts,delivery-runtime \
  --test durable_artifacts --test outbox --test authenticated_artifacts
```

## Retained Temporal admission history

The development client explicitly rejects reuse of a workflow ID for each
admission start command while Temporal retains its history. The Host integration
test closes an exact registry run after observing its completed children. A
fresh client must receive Temporal's already-started error. The test compares
the complete retained history and the independent synthetic native peer ledger
before and after the rejected start. A separate binary test checks the SDK
options, and the runtime mutation harness changes the closed-run policy to
allow reuse. The harness requires the named assertion to fail after successful
compilation.

Use the pinned isolated builder and a disposable checkout. Build the
`delivery-runtime` image without acquisition and use its generated manifest as
the development build record in that checkout. The integration harness verifies
the pinned source, dependencies and executable bytes before starting the image.

```sh
python3 tools/offline_rust.py test --features temporal-runtime
python3 tools/check_runtime_mutations.py
python3 tools/prepare_temporal_runtime.py --features delivery-runtime
cp local/runtime-prepared/manifest.json docs/runtime-build.json
python3 tools/test_admission_runtime.py --platform /path/to/pinned-platform \
  --platform-prepared /path/to/prepared-platform \
  --core-prepared local/runtime-prepared --report local/admission-recovery.json
```

The pinned Docker builder was unavailable during local verification. The new
binary, mutation and isolated Temporal checks have no observed result for this
candidate. Actual history deletion, corruption and retention expiry remain open.

### When the original histories are missing

Core #19 still needs a server observation for this case. `Lane.restart()`
retains its database volume. The closed-registry test above reads the original
history even after the rejected start. Neither operation creates this fault.

The optional diagnostic below calls the actual `RegistryState::admit` decision
in `src/runtime.rs`, immediately downstream of the verifier. It uses no server,
Host, or destination. On `ebd28e895ec7f32afec8e7305ed9f6e8b177b977` the same
request returned `duplicate_delivery` with retained state. Changing its operation
and normalized digest, or just its digest, produced `delivery_conflict`. When each
request was the first input to a separate empty state, all three returned
`admitted` with the same job ID. The job ID derives from task and revision.
These results establish which prior information the decision needs. They do
not measure downstream effects.

```sh
cargo test --locked --offline --features authenticated-artifacts,delivery-runtime \
  --test runtime observe_registry_history_boundary -- --ignored --exact --nocapture
```

`HostAdmissionRegistry::admit` verifies current authority and updates workflow
state. `HostPorts::verify` reads the current exact-request script. Core's
separate signed grant store records the request authorized by the issuer and
its revocation. Neither records successful use of an admission. The pinned Host
adapter's `snapshot` looks up the operation, then compares the whole Host
binding. This omits the delivery namespace and ID, content digest, grant and
predecessor. Its SQLite open path can initialize a new store. Later Core
artifact acceptances and outbox reservations record distinct downstream
operations. A native job may have run before any of those records existed.

`start_host` returns the Temporal registry run ID. For both `admit_host` and
`host_registry`, the caller must retain and supply this original run ID with
the registry ID. Malformed or missing locators fail during CLI decoding before
connection. Each SDK RPC uses that exact execution in the configured development
namespace. An update response referring to another run stops before polling or
reporting an outcome. An omitted run ID in an accepted response leaves the SDK
handle bound to the caller's original run. `NotFound` never triggers a start.

If the caller lost the original start response or cannot establish its
provenance, this recovery path has no trusted locator. The explicit `start_host`
bootstrap command still exists. Who may bootstrap a genuinely unused namespace
and how to establish its prior use after history loss remain open. The caller must authenticate its saved locator. A well-formed ID for
another existing run selects that run. `native` and `cancel_native` still address a child
by deterministic job ID, and generic `history` reads only by workflow ID.

For a future composition pin, the offline `host-registry-capabilities` query
returns an exact versioned marker for both run-pinned commands. A caller can
check the installed executable before starting Temporal and must fail closed on
an absent, failed or different marker. The current composition pin predates
this command and requires its separately reviewed legacy request shape. The
capability query, Rust command tests, scaffold and formatting passed locally on
this candidate; installed service recovery remains unrun.

The `host_registry` binary tests use the pinned SDK's in-process callback
transport to decode the serialized query, update and poll protobufs. They cover
invalid input, missing history, a changed response run and typed results on the
original execution. These tests require no server. Run them with:

```sh
cargo test --locked --offline --features delivery-runtime --bin temporal-runtime host_registry
```

**Disposable server test awaiting execution.** Run `tools/test_admission_runtime.py --history-loss`
on platform `96eb567ef32c68c52c19ea8fd77f11e5340e291b` with the existing
prepared `delivery-runtime` client/worker and synthetic Host/peer. Keep the
original checkout and store untouched.

1. In each independent fixture, record the full original admission, registry
   and child run IDs/histories, and observe the Host's terminal job and its
   native peer's committed launch, session, binding and terminal observation.
   Shut down the original lane and close the external connections. Preserve the
   original Host and peer databases in the fixture's private mount.
2. Start a different `Lane` with a new Temporal volume, the same namespace
   and unchanged authority policy. Record both volume IDs. Before starting any
   replacement registry, prove the new server is ready and returns explicit
   workflow `NotFound` for each original registry/child execution by exact ID
   and run ID. Empty visibility, an unavailable server and a timeout are
   insufficient. Use fresh clients/workers. Keep the first lane's history
   capture available to the independent observer only.
3. Submit one first request per replacement fixture. Use the exact original in
   one, a changed operation and digest under the old delivery/task/revision in
   another, and a digest-only change with the original Host binding in a third.
   Give each request exact, current synthetic authorization so denial cannot
   be explained by a stale grant. A preceding exact replay in the conflict
   fixture would hide the gap by creating a new reservation.
4. Require a bounded, observable hold/denial unless the original full binding
   has independently verified evidence permitting read-only recovery. Capture
   the client outcome, original/replacement IDs and worker disposition. A
   new admission, completion inferred from a shared job ID, or a second launch
   fails the check. Observe the independent ledger before and after the worker
   settles, including any late scheduled work. Require no new launch/cancel,
   session, changed binding, alternate target, or contradictory terminal state.
   Count every effectful call. `sessions.operation` is unique, and
   `NativePeer::launch_inner` records a launch before its insertion attempt.
   As an observer control, a copied trace with an extra launch of the same
   operation and an unchanged session table must fail.

The local preflight found the pinned Linux ARM64 CLI 1.10.0 (server 1.32.2),
SHA-256 `1d08e4e0ec7ce5397681aefe14a4ee9b738a56ca974974bfaf5a18ea922c0bc5`.
The prepared manifest's platform pin digest matched the platform checkout.
Docker had no active daemon and the Podman VM was stopped. The available old
Core manifest lacked `features` and `runtime_artifact.validate` rejected its
image ID against this checkout. The server test awaits a running disposable
Linux container engine and a validated Core image built from this source with
exact `delivery-runtime` features. No history-loss server receipt exists for
this diagnostic. Replacing a fresh test volume would qualify only whole-store
loss with surviving external effects. Individual history corruption, retention
expiry, and physical power loss each require their own evidence.

### Running the history-loss regression

The opt-in test uses the existing synthetic Host admission workload. Each of
its two repetitions closes the first Platform lane before creating three new
lanes. SQLite backup copies the quiescent Host and peer databases into each
worker's private mount. Only the observer retains the original histories.
Before and after explicit replacement bootstrap, the test requires the old
Core Query and Update to fail with a workflow-specific gRPC NotFound. It also
polls a known completed update through the pinned Temporal CLI. The replacement
receives one deliberately invalid control update with that same update ID after
the stale admission test. Polling this marker on the replacement must succeed,
and its recorded outcome must be denied. The old run's poll must still fail.

The observer checks the replacement history for unexpected accepted updates,
scheduled activities, children and timers. It compares the whole Host state row,
every peer call, and every session before and after worker teardown. The JSON
report retains original run IDs and histories, exact-run Describe and GetHistory observations
before and after replacement, Core and Platform revisions and prepared image/binary
hashes, the verified Strix guest closures when present, volume names, negative responses,
replacement history hashes and the original effect observations. All fixtures
use scripted current authority and disposable local peer data.

Prepare the synthetic Core runtime and its separate read-only Cargo example in
an independently admitted disposable Linux builder using the source-bound Cargo
cache, pinned builder and verified SDK archive. This command builds offline.
For the x64 archive-config builder, PR #46 qualified `DOCKER_BUILDKIT=0` for
Core packaging. Scope that setting to this command.

```sh
DOCKER_BUILDKIT=0 python3 -B tools/prepare_temporal_runtime.py \
  --directory "$CORE_PREPARED" --features delivery-runtime --history-loss-observer
```

Preparation stages `manifest.json`, `history-loss-observer` and a candidate
`history-loss-build.json` in the prepared directory. The example has no runtime
CLI entry point. It is mounted read-only in the owned worker and makes a single
generated gRPC call to the private Temporal endpoint per invocation. It accepts
only the fixture registry or child, a canonical original or replacement run
ID and, for polling, the specific update ID. Query and Update still use Core.

The reviewed record for this test belongs at `docs/history-loss-build.json`.
Qualification pins the Core commit and reads the regular Git blob once. Both
repetitions share the parsed record and report its commit, blob ID and byte
digest. A divergent working copy or moved HEAD invalidates the qualification.
Review the runtime image, executable, source and inventory hashes plus the helper
source and executable hashes, architecture and immutable builder ID. The existing
`docs/runtime-build.json` continues to identify the other qualified feature set.
Until a reviewed record exists, this service test is blocked. The report includes
the reviewed record's digest and observed source, image, helper and runner
identities. The protected review must bind the report to the exact source and
guest. Use default BuildKit for the Platform lane, including its preparation
from the verified CLI archive and license. The prepared test command is

```sh
python3 -B tools/test_admission_runtime.py --history-loss \
  --platform "$PLATFORM" --platform-prepared "$PLATFORM_PREPARED" \
  --core-prepared "$CORE_PREPARED" --report "$REPORT"
```

Temporal CLI 1.10.0 can render a typed error as plain text. The test requires
the matching raw Describe, GetHistory or Poll RPC to return gRPC status 5 and a
workflow-specific missing-execution detail. Every explicit workflow and run
identifier in CLI, typed and Core errors must match the requested execution.
An explicit conflicting status or locator fails. For original and replacement positive controls the raw response must
identify the expected execution, and the completed update must return the
known outcome. No server result has been recorded for this new test.

The standalone observer controls run with
`python3 -B tools/test_admission_history_observer.py`. They use real SQLite
files and synthetic protocol fixtures. The separate locked SDK tests above
cover Core's accepted-update Poll after a nonterminal server reply. The CLI and typed
polls check server state across replacement. The test does not restore lost
admission history, supply authority to bootstrap a new production registry,
pin native child query or cancellation commands, or simulate selective history
expiry or corruption.

## Admission authority schema

The local SQLite admission verifier checks all four v1 tables and four
retention triggers in the same read-only snapshot as the assertion, key, and
revocation. An absent or changed revocation trigger blocks dispatch even when
the version marker and signed grant still look valid. The schema version stays
at 1 and the historical definitions are unchanged. Synthetic bootstrap uses
the same definitions and commits its DDL and version marker together.

The fresh-process regression replaces the revocation delete trigger with a
no-op or removes it, then deletes the revocation for an otherwise valid signed
grant. It invokes the existing authenticated dispatch port with a synthetic
adapter. The independent observer checks that neither the call log nor the
effect receipt exists, and SQLite readback checks that the verifier left the
damaged schema untouched. The deliberate mutation ignores the schema-check
error so the same regression must detect a dispatch.

```sh
python3 tools/offline_rust.py test --features verified-authority --test authority
python3 tools/check_authority_mutations.py
```

On base `7f9676a95004039dfaea4c1bdc667fb386ad5e12`, SQLite 3.54.1 confirmed
that all eight historical DDL definitions match and reproduced the controlled
revocation loss in a separate process. The scaffold, Rust formatting, static
quality and Python suite passed locally. The pinned Rust builder could not reach
the local Docker daemon, so the Rust regression and mutation await isolated
execution. The toolchain manifest SHA-256 is
`d768124d266e0e5e2a49731a0f20b0a4c5252fea6dfa9e31f2d50ed7c72f77f7`.

A revocation lost while the exact schema still appears intact can escape this
check. SQLite authority schema validation leaves Temporal history corruption,
storage-device faults and power-loss qualification open under Core #19.

A separate fresh-process test covers an unreadable revocation index with intact
schema and table data. It verifies a signed grant for admission and dispatch,
records its revocation, and confirms that the verifier's lookup finds it. The
test checkpoints the disposable database and damages one byte in the index
page used by that lookup.

Before and after the child runs, a separate read-only connection sees the
same schema, signed grant, current authority state and trusted key. It
verifies the signature and reads the revoked grant ID by scanning the table.
The indexed lookup returns SQLite's corruption error. The child exercises
both the admission check and the final authenticated launch guard. The parent
requires a denied launch for the original binding, no native session, no
synthetic adapter call or effect receipt, and the exact damaged database bytes.

```sh
cargo test --locked --offline --features verified-authority --test authority \
  corrupt_revocation_index_blocks_fresh_admission_and_launch -- --exact
```

This component test uses a synthetic issuer and local SQLite files. Temporal
history loss, persistent-device failures and restoration after power loss
still require separate evidence for Core #19.
