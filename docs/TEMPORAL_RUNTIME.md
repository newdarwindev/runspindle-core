# Local Temporal development checks

Read [runtime semantics and limits](../specs/runtime.md) before running. All inputs
are synthetic. Public `activate()` and operational acceptance gates remain blocked.
There are no provider, browser, native app-server, delivery or production calls.

Pinned SDK 1.2.0 source is
[`c675c32469af707e1c979a7b808c70b4a0608b82`](https://github.com/temporalio/sdk-rust/releases/tag/v1.2.0).
Cargo.lock records every downloaded crate checksum; the SDK crate's own VCS
metadata resolves to that source revision. [Dependency inventory](runtime-dependencies.json)
records licenses/notice hashes before execution; preparation copies notices into
the local runtime image. [Toolchain pins](../temporal/toolchain.json) include the
Rust1.94.1 base image, exact Linux arm64 builder image, recipe/protoc/Clippy hashes and
package version. Exact Clippy1.94.1 acquisition is recorded in the dependency
inventory; feature-enabled offline Clippy runs in the qualified builder. Native macOS runtime build was unavailable because host `protoc`
is absent; actual SDK tests use the pinned Linux container. Other engine targets
or mismatching preparation artifacts fail closed without emulation/fallback.

Prepare dependencies explicitly (network acquisition is allowed only here):

```sh
python3 tools/prepare_temporal_runtime.py --acquire
```

When `/srv/builds` is mounted, set `RUNSPINDLE_CARGO_HOME`,
`RUNSPINDLE_PREPARED_CARGO_TARGET_DIR`, and `RUNSPINDLE_BUILDS_UUID` to paths on
that volume and its filesystem UUID. The preparer refuses to run with default
paths on a host with `/srv/builds` mounted, validates the mount before creating
output, uses that Cargo home for both host acquisition and the isolated builder's
read-only registry mounts, and mounts the container target at `/cargo-target`.
`--acquire` fetches the locked crate set before offline metadata inspection;
without it, missing cached crates fail without network access.

The reviewed exact builder is a local prepared artifact, not a published image.
If absent, the pinned recipe can acquire a candidate, but any different image ID
blocks qualification and requires a separately reviewed toolchain pin. It never
silently substitutes a floating builder tag. The current lane is qualified on
Linux arm64 Docker29.9.2; this is not a universal installation claim.

Subsequent builds use cached crates with `--locked --offline` and Docker
`--network none`. Source hashes must remain unchanged while building. Preparation
writes ignored `local/runtime-prepared/manifest.json`; the reviewed
[runtime build record](runtime-build.json) pins source bytes, actual executable
SHA256, dependency inventory and immutable image ID. `tools/runtime_artifact.py`
checks that record, source hashes and image labels, creates a nonrunning/no-network
container to extract/hash the actual binary, and verifies cleanup **before** tests.
Missing/mismatching evidence is non-success; mutable manifest claims alone do not
qualify an image. A new source/image requires new reviewed build evidence.

Prepare platform's CLI1.10.0 lane separately using exact merged platform commit
`96eb567ef32c68c52c19ea8fd77f11e5340e291b`, then run:

```sh
python3 tools/test_temporal_runtime.py \
  --platform /path/to/merged-platform \
  --platform-prepared /path/to/platform/local/temporal-prepared
```

The platform context owns an internal Docker network with isolated gateway mode,
no published ports/UI, a disposable database volume, all workers/clients, readiness
and process deadlines and cleanup on failure/cancellation. Prepared tests perform
no downloads. Real Temporal workflow/history calls, not a process-start probe,
produce the recovery observations. The cancellation race uses a bounded async
peer barrier, a persisted pre-release cancellation snapshot, an independent Online
return receipt and actual history event order; it does not depend on a fixed sleep
window. Same-version replay happens against histories
fetched from that real database and invokes no activity ports.

Language checks (inside the exact prepared builder, no egress):

```sh
cargo test --locked --offline --features temporal-runtime
cargo clippy --locked --offline --features temporal-runtime --all-targets -- -D warnings
cargo fmt --all -- --check
python3 tools/check_runtime_mutations.py
python3 -m unittest discover -s tests -p 'test_*.py'
python3 tools/check_scaffold.py
```

The first two commands need the prepared Linux container/registry cache and target
directory as shown in `tools/prepare_temporal_runtime.py`; they are not asserted as
native macOS checks. The mutation script disables CLI linking in throwaway source
copies solely for registry-component tests; it must observe assertion failures,
not compilation failures. It cannot mutate the real workspace. GitHub CI and
live acceptance remain unverified/not-run; optional absent CI does not establish
runner capacity, deployment or full system acceptance.

## Current x64 prepared runtime candidate

On 2026-12-07, the current Core source pin was built with the verified x64
builder archive. The generated image ID is
`sha256:fc9238c2f363bf70fb0c17707393ed17f9d1b7575d96ca54b7485d1154f7d4cf`;
source and executable hashes match the recorded values. Independent
`runtime_artifact.validate` extracted the actual image executable and verified
its hash, labels, source inventory, and image identity. The
[preparation receipt](runtime-preparation-run-20261207.json) records the exact
pins. Cargo output, caches, and verification scratch were kept on the UUID-mounted
`/srv/builds` volume. This prepares the dependency artifact only; H02/H07
composition runs remain not run.
