# Core issue 88 contract matrix

**Evidence class:** local component tests on Core `8fd353625fb7724ae0aadd4b6ff16a36b4b3c898`.
This record maps the test coverage observed on that source revision. It does not qualify a deployed Core or an
upgraded Temporal history.

## Recorded component coverage

| Contract area | Independent checks |
| --- | --- |
| Rejected transitions and immutable delivery identity | `tests/contracts.rs`: `state_transition_matrix_rejects_skip_repeat_and_regression`, `all_transitions_reject_changed_digest_identity_revision_or_policy`, `delivery_id_and_destination_conflicts_reject_in_every_reserved_state`; `tests/sequence_contracts.rs`: exhaustive artifact action traces through length seven. |
| Storage version and durable artifacts | `tests/durable_artifacts.rs`: `versioned_artifact_store_requires_original_tables_and_safety_triggers`, `open_artifact_handles_deny_operations_under_incompatible_schema`, `stored_byte_tampering_cannot_inherit_acceptance`, `fresh_process_after_acceptance_commit_reuses_exact_bytes`, and `corrupt_retained_validation_blocks_fresh_process_byte_release`. |
| Malformed adapter and reply handling | `tests/browser_effect_wire.rs`: `malformed_unbound_future_duplicate_and_oversized_observations_stay_unknown`; `tests/envelopes.rs`: `malformed_and_mismatched_context_never_reaches_adapter`; `src/bin/host_registry/tests.rs`: full locator decoding and update-result redirect rejection. |
| Stale authority, duplicate queue work, and reconnect | `tests/host_runtime.rs`: `concurrent_stale_actor_never_inherits_current_launch_or_cancel`; `tests/browser_registry_process.rs`: fresh-process duplicate, competing-process reservation, and crash recovery; `tests/browser_effect_registry.rs`: `reservation_reopen_duplicate_never_resends_or_returns_stale_confirmation`. |
| Durable replay/tamper boundary | `tests/durable_artifacts.rs`: reopened exact bytes, stored-byte tampering, and incompatible schema records. |

## Validation run

`CARGO_HOME=/srv/builds/cargo/core-pr83-diagnostic-registry-20261204 cargo test --locked --all-features --all-targets`
passed on the recorded source revision. Cargo used the PATH launcher, which verified the UUID-mounted
`/srv/builds` volume and placed build output there. The all-features run reported 11
ignored tests: the real Browser/Tether integration tests require their explicit
pinned packages, and the history-boundary test is diagnostic-only. No live provider,
native adapter, or GitHub Actions run was performed.

`python3 tools/check_scaffold.py` and `git diff --check` also pass. The older
`docs/local-contract-tests.json` remains the historical November record and was not
rewritten to imply current-source results.

## Remaining acceptance

Cloned active database records are not qualified as a multi-writer topology; the
component explicitly declares multiple registry authorities unsupported. That case
needs its own independent fixture before any copy/recovery claim.

The current-source pinned Temporal replay remains unqualified.
`docs/runtime-tests.json` records an older source base. In the historical run
above, the pinned x86_64 builder archive could not be reconstructed with its
exact digest. The later [x64 preparation receipt](runtime-preparation-run-20261207.json)
records prepared dependency artifacts only, not a Temporal replay. Deterministic
signal/cancel history ordering, stale-queue reconnect, and durable-store replay
still need verification against the current exact source. No Temporal SDK or
workflow upgrade compatibility is claimed.

Core issue #88 remains open for that exact pinned replay and any gaps it exposes.
