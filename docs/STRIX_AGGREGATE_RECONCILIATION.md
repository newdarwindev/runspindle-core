# Core Strix aggregate reconciliation (report only)

The aggregate **validation / strix-linux-x64** is an existing protected
check. Its workflow uses `always()`, so GitHub can queue the aggregate
after a required partition fails or is canceled. Queued is not the same as
eligible to produce a passing validation receipt. This observer does not
change that workflow, its App, runner labels, admission, slots, registration,
or the raw GitHub status. It has no Actions client or write path.

## Read the exact sample

1. Read `GET /repos/newdarwindev/runspindle-core/actions/runs/{run_id}`.
   Verify workflow **417698608**, path `.github/workflows/validation.yml`,
   run ID, attempt, immutable head SHA and head ref.
2. Read all pages of **that attempt** via
   `GET /repos/newdarwindev/runspindle-core/actions/runs/{run_id}/attempts/{attempt}/jobs`.
   A latest-run job listing or a partially successful page fetch is not a
   substitute. Recheck run identity after paging. Record the earliest
   observation timestamp across the successful run, job, and current-head
   reads; do not use the workflow's last-updated time as freshness.
3. Read the current subject head independently: that exact PR in the same
   repository for a `ci/strix-pr-N-SHA` ref, or the actual `main` ref for a
   main run. A mismatched repository, wrong PR, unrecognized route, or
   missing current-head observation is not a negative assertion.
4. Use normal local Git reads to make the exact observed SHA available in the
   review checkout. Do not substitute current main. Run
   `python3 -B tools/core_aggregate_dependencies.py --repo /path/to/core < observation.json`.
   This command does not contact GitHub. The JSON envelope is deliberately
   allowlisted: `schema_version: 1`, `observed_at` (UTC to a whole second),
   `repository`, `workflow_id`, `workflow_path`, `run_id`, `run_attempt`,
   `head_sha`, `head_ref`, `aggregate_job_id`, `subject`, and `jobs`.
   `subject` has `kind` (`pr` or `main`), `number` (PR number or null),
   and `current_head_sha`. Each `jobs` row retains only GitHub's `id`,
   `name`, `run_id`, `run_attempt`, `head_sha`, `status`, and `conclusion`.
   Do not include URLs from arbitrary input, runner names, logs or credentials.

The classifier validates the exact committed partition manifest and reviewed
workflow blob. The aggregate's seven direct partition prerequisites include
`mutation_2`; the five authenticated-artifact shard jobs are its transitive
prerequisites. A new workflow blob is **unknown** until its graph is reviewed
and the observer's allowlist is updated. Observations older than 120 seconds
or from the future, missing/duplicate/mixed rows and unrecognized source all
stay unknown. Report fields are independent of the runner authority.

| Disposition | Meaning | Operator guidance |
| --- | --- | --- |
| `blocked` | One or more exact same-attempt prerequisites completed other than success. | Open the exact failed/canceled jobs. Review and qualify any corrective source change before requesting a separately authorized replacement. |
| `waiting` | No terminal failures, but a required partition or shard is not finished. | Wait and reobserve; compare with existing runner/slot evidence independently. |
| `dependency_ready` | All same-attempt prerequisites are successful on the current head. | Analyze the existing signed route and slot predicates separately. This is not proof of receipt validity or admission. |
| `obsolete` | Fresh independent read shows the same subject has a different current head. | Verify the exact replacement run/check and independent teardown/claims before seeking separate approval to retire the predecessor. |
| `unknown` / `not_queued` | Identity, freshness, inventory or exact source was unverified / aggregate is no longer queued. | Refresh the missing evidence / follow the observed job, without modifying anything. |

## Replacement and retirement checklist

- Preserve the old run, raw statuses and logs. Do not rerun an unchanged
  failure just because a slot is free. Never relabel failed or canceled as
  success and never substitute a receipt from a different attempt or head.
- For a reviewed correction, use the existing exact-head CI publication and
  signed route, after verifying the current PR head, approval and available
  compatible capacity. No new workflow, route, branch-protection exception,
  empty commit, or manual registration is required by this report.
- Observe the replacement independently: exact repo/workflow/head/run/attempt,
  fresh partition and shard results, required aggregate result and registry/
  guest/lease teardown. If issue scope remains unknown, report it rather than
  claiming recovery.
- Retirement is a separate authorized action, never automatic. Verify the
  replacement, attempt ownership, and that the predecessor has no active
  claim/resources. Leave old evidence intact and use normal approved controls
  only. The observer itself emits no cancellation, rerun, or deployment.

## Evidence boundary

Public source observations motivating the sanitized synthetic tests:
[Core #91 attempt](https://github.com/newdarwindev/runspindle-core/actions/runs/50113739713)
had a failed mutation and a canceled mutation; its same-attempt aggregate
was queued.
[Core #92 attempt](https://github.com/newdarwindev/runspindle-core/actions/runs/50117569034)
had canceled quality and a queued aggregate. These are historical observations,
not a claim that either is still queued or has since been retired. The
classifier and tests do not run workflows or qualify live CI.
