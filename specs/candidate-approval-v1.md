# Exact candidate approval v1

Status: opt-in bounded Core component candidate for issue #157. The Rust module
implements signed approval, evidence re-read, generation fencing and immutable
retention. This does not claim an authoritative production issuer, runtime
activation, serving integration, or joint qualification.

## Purpose

An optimizer score, successful evaluation, artifact acceptance, or serving
readback does not approve a model candidate. Approval is a separately
authenticated decision over immutable candidate bytes and the complete
evaluation evidence used to make that decision.

The v1 approval scope is one candidate in one serving namespace and generation.
It never grants provider access, changes task permissions, starts a load, or
allows output publication by itself.

## Approval subject

The canonical approval request binds all of the following:

- protocol version `runspindle.candidate-approval.v1`;
- serving namespace and generation;
- candidate identifier, revision, artifact identifier and SHA-256 digest;
- baseline identifier, revision and digest;
- locked dataset manifest digest and held-out split digest;
- evaluation, safety, cost and budget receipt digests;
- exact predecessor candidate reference for rollback;
- policy revision and approval request identifier.

Every identifier is closed-schema, bounded, and validated. Digests are
lowercase SHA-256 hex. The canonical encoding rejects duplicate keys, unknown
fields, floats, noncanonical aliases, trailing bytes and oversized messages.
The approval signature has a domain distinct from producer, validator,
admission and delivery signatures.

## Verification and retention

Core resolves the approver key and role from current authoritative trust state
for each verification. Requests cannot supply or select trust roots. The
signature covers the complete canonical request. Verification also checks:

1. candidate bytes read from the immutable Core artifact store hash to the
   declared candidate digest;
2. each evidence object exists, is immutable, and hashes to the declared
   digest;
3. the locked split and baseline references match the evaluation receipts;
4. measured spend and provider calls remain within the cumulative budget for
   the approval store across all namespaces and generations; later requests may
   not raise the ceiling established by the first approval, and the requested
   ceiling does not exceed the current TrustSource grant; all required safety
   and held-out gates pass;
5. approval authority is valid for this namespace, candidate, policy,
   generation and time interval;
6. the request generation equals the current generation and the predecessor
   digest equals the current approved candidate.

The immutable approval record retains the exact request, signature, signer
identity, trust epoch, evidence references and receipt digest. Duplicate exact
requests return the retained record. Any changed candidate bytes, evidence,
policy, namespace, generation, predecessor or signature conflicts and fails
closed. Stale generations cannot replace a newer record. Records are bounded;
capacity exhaustion rejects new approvals without evicting history.

The current SQLite trust adapter treats protected database write access as its
local operator trust root. Grant rows and revocations are immutable, and each
resolution reopens the store. A separately signed root-provisioning and
deployment key lifecycle are not part of this candidate.

## Serving boundary

Approval is an authorization fact, not a serving observation. A separate
serving controller must load only the approved digest, independently attest
the loaded digest before settling an interrupted load, and retain the prior
approved version until the new load is observed. Rollback must identify the
exact approved predecessor and its generation. A failed, unavailable or
conflicting readback remains unknown and cannot be reported as a successful
load or rollback.

No model output is publishable merely because the candidate is approved or
loaded. Output readback and output authorization remain separate.

## Required Core tests before any qualification claim

- correct signed request for the current generation succeeds;
- forged signer, unsigned input, wrong role, revoked key and expired request
  fail without a retained approval;
- changed candidate bytes and every changed evidence digest fail;
- missing cost, safety, held-out or budget evidence fails;
- reject new requests that use a stale generation, skip a generation or name
  the wrong predecessor.
- an exact replay still has to pass current authorization and evidence checks.
  It returns the retained approval without changing state, even after a newer
  approval advances the namespace.
- capacity, concurrent conflict and fresh-process recovery retain the same
  exact approval or fail closed, including simultaneous approvals in separate
  namespaces sharing the global budget;
- successive accepted generations aggregate approval costs under the
  original global ceiling; a different namespace cannot raise that ceiling;
  an over-budget generation or raised ceiling fails without retaining an
  approval;
- none of these cases starts a serving load or changes the current approved
  version.

Qualification still requires the Core-only mode and the joint pinned
Core/Refinery scenario to pass independently, including a deliberately broken
case detected by the independent scorer. Live provider trials remain separate.
