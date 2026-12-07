# Reading CI partition timing

The existing partition entry point emits one `partition_timing` JSON line to
stderr when called with `--output`. It is diagnostic only and is not written to
the required-check receipt or used in the aggregate verdict.

- `binding_ms` covers manifest, instance/image and GitHub/source checks.
- `body_ms` covers preflight, source fingerprinting and partition checks.
- `configured_checks[].elapsed_ms` reports measured wall time by configured
  check, including Rust test and Clippy as separate checks. Missing durations
  are `null`, not zero. A Cargo test check can still include compilation and
  test execution; this is not a split of those phases.
- The record excludes checkout, queueing, runner setup, receipt output and
  teardown. It contains no raw check output.

[Core's ordinary main validation](https://github.com/newdarwindev/runspindle-core/actions/runs/47494349053)
measured 6m21s for the whole Rust partition step. Use the new per-check
measurements to choose which command to profile in more detail. Match the
source, workflow, runner image, toolchain and check before comparing. These
measurements do not establish cache hits or speedup. The separate
authenticated-artifact shard jobs do not run this entry point and are not
covered by this record.
