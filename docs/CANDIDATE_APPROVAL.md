# Core candidate approval component

The opt-in `candidate-approval` Cargo feature exposes
`candidate_approval::ApprovalStore`. It uses the existing pinned Ed25519,
SQLite, Serde and SHA-256 dependencies. The default build does not activate the
feature, install a trust source, or affect the existing artifact acceptance
path.

The feature includes an operator-managed SQLite `TrustStore` and
`SqliteTrustSource`. Grant records are immutable, revocations are retained, and
the read source reopens the database on each resolution so key rotations and
revocations are visible. Database write access is the trust root for this
adapter; there is no separate signed root-provisioning protocol or production
key lifecycle in this candidate.

`ApprovalRequest::signing_bytes` creates a domain-separated canonical message
that binds the serving namespace and expected generation; candidate, baseline,
dataset, held-out split, evaluation, safety, cost and budget artifact
references; exact predecessor artifact reference; policy; request id; signer key identity; and
validity interval. `ApprovalStore::approve` resolves the signer on every call,
requires the current candidate-approver role and exact namespace/candidate/
policy/generation grant, verifies Ed25519, and reads every referenced immutable
artifact from Core's existing artifact store. Typed evidence rejects unknown or
duplicate fields. Evaluation, safety, measured spend and call counts must pass
the held-out and request-bound budget checks. Spend and provider calls are also
aggregated across all accepted approvals in the database, across namespaces
and generations. The first accepted request establishes the ceiling; later
requests may keep or lower it, never raise it. The requested ceiling must also
fit within the current TrustSource grant. Aggregation is recomputed
transactionally from immutable retained approvals, so exact replay does not
charge twice and failed requests do not consume budget.

The independent approval database retains canonical request bytes, signature,
signer, trust epoch and receipt digest behind immutable rows. An immediate
transaction enforces one approval per namespace/generation, exact replay
idempotence, predecessor continuity and bounded history. It records an approval
head only; it does not load or activate a candidate, observe serving state,
authorize output, call a model provider, or implement rollback itself.

## Checks and remaining scope

`CARGO_TARGET_DIR=/srv/builds/cargo cargo test --features candidate-approval
--test candidate_approval` passes synthetic tests covering exact replay after
reopen and generation advance; forged, expired, revoked and wrong-role
approvals; failed safety, held-out and budget evidence; cumulative global budget
enforcement; trust grant, exact-scope lookup, revocation and key rotation; and
eight-contender same-generation and cross-namespace races. A seventh test
checks the upper generation bound and rejects malformed predecessors and
predecessors from a different lease before signing. The focused lint check
uses `cargo clippy --offline --locked --features candidate-approval --test
candidate_approval -- -D warnings`.
`cargo fmt --all
-- --check`, `git diff --check` and `python3 tools/check_scaffold.py` pass.

The trust source is operator-managed and tested only with synthetic keys. Its
database write boundary is not yet provisioned by an independently signed root
or qualified in deployment. There is no signed runtime wire adapter, independent
Core-only receipt, or Core/Refinery joint serving run. No production serving or live model
qualification is claimed. Root issue #157 remains open until those lanes and
the exact predecessor/loaded-digest recovery are qualified.
