# Job and coverage contract

## Scope and owner

Jetstream owns durable direct-PDS source state, jobs, policy-scoped
reconciliation, checkpoints and current-state coverage. Relay source admission
and lifecycle remain Relay-owned. A [TECH-637 recovery receipt](https://linear.app/hypercerts/issue/TECH-637/persist-cross-service-recovery-receipts-for-admitted-pdss)
must bridge those owners before Relay clears a source recovery requirement.

When Relay receives an upstream `OutdatedCursor` notice for an enabled source,
it durably records bounded continuity-loss evidence and arms at most one source
recovery at the next source revision with a source handoff. Repeated notices
while recovery is pending coalesce into the open continuity-loss episode without
an immediate revision bump or additional handoff, and mark that the pending
recovery cannot be assumed to cover the newer loss. A matching receipt records
its completion, then arms exactly one fresh covering recovery at the next source
revision; only that follow-up receipt resolves the episode for its exact source
and policy revision. Disabled, removed, and banned sources record evidence
without reactivation or recovery work, and unmanaged sources record evidence
without arming or creating source policy. The private source view exposes the
latest bounded episode: requested cursor, first resumed sequence, notice count,
follow-up requirement, and resolution time.

Before Jetstream commits a changed collection policy, its executor first
advances Relay's durable expected policy revision for every enabled source over
the private control seam. Relay atomically records that revision and re-arms
`RecoveryRequired`. If Relay cannot persist an advance, Jetstream rejects the
policy change; it does not create policy work that an older receipt could
acknowledge. After persisting a successful job completion, Jetstream submits Relay's
`POST /hypercerts/v1/source/recovery-receipt` with the exact admitted PDS,
Relay source revision, Jetstream policy revision, job ID, and bounded durable
completion boundary. Relay persists that composite receipt and clears
`RecoveryRequired` only while the enabled source still has that exact source
and mirrored policy revision. An old receipt and a policy advance serialize at
Relay: if the receipt arrives first, the advance re-arms recovery; if the
advance arrives first, the receipt is rejected. Stale, removed, or disabled
sources reject the acknowledgement. Plan 006 owns the private sender and
completion proof; a submitted job is not itself a receipt. These endpoints are
trusted internal Jetstream-to-Relay control seams, not administration or browser
APIs.

The private Jetstream interface provides:

- `GET`, `POST` and `DELETE /hypercerts/v1/sources`;
- `GET /hypercerts/v1/jobs`, `POST /hypercerts/v1/jobs`, and
  `GET /hypercerts/v1/jobs/{id}`;
- `POST /hypercerts/v1/jobs/{id}/cancel` and `/retry`;
- `GET /hypercerts/v1/coverage`; and
- `GET /hypercerts/v1/snapshot-rejections`.

Job requests and retry/cancel actions use durable, separate receipt namespaces.
`POST /jobs` accepts an optional JSON `requestId` of at most 128 bytes. The same
nonempty request receipt returns its prior job; reuse with a different PDS or
reason returns conflict. `POST /jobs/{id}/cancel` and `/retry` accept an optional
`Idempotency-Key` header of at most 128 bytes. Reuse with a different job or
action returns conflict. Without a receipt, repeated job requests coalesce only
applicable pending or running work; a later unkeyed request after terminal work
may create a new job.

`GET /jobs` lists jobs by latest run first. A job's latest-run key is the newest
of its recorded `lastProgressAt` and `lastFailure.failedAt`; when neither activity
time exists, its recorded creation time is the fallback. Ascending job ID breaks
ties, and a job with no activity or creation time sorts last. The optional exact
`pds` filter keeps that order. `nextCursor` is the ID of the last returned job
when the page is full, and an `after` value that names no job returns `400` with
`invalid_cursor`. A cursor resolves by the named
job's current position: progress or failure activity can move a job on a fresh
listing, and an existing job ID remains a valid cursor. Jobs created or moved
before the cursor appear on a fresh listing.

`GET /jobs` also accepts one optional `state` filter: a durable job state
(`pending`, `running`, `incomplete`, `failed`, `canceled` or `complete`), or
`active` for pending and running jobs. It filters the durable `state`, not
`diagnostics.execution`, and keeps the latest-run order. Any other value,
including a differently cased one, returns `400` with `invalid_state`; the state
is validated before the cursor. The cursor is resolved against the unfiltered
order, so any listed job ID remains a valid `after` under any combination of
`state` and `pds` filters.

Job list/detail and coverage responses, including coverage summaries, include
optional camelCase `lastProgressAt` after a successful durable inventory or
repository checkpoint. It is omitted when no date is known, including for legacy
jobs without the field. Claims, reads, failed repository attempts, failed
checkpoint writes, and no-op inventory checkpoints do not advance it. Durable
`RepositoryRetry` JSON similarly uses optional camelCase `failedAt`; a legacy row
without that date remains unknown. Repository retry rows are not part of the
current job-summary HTTP routes.


Jetstream's durable per-DID repair pipeline gates live events for a DID while
a failed-repo retry or direct-PDS job reconciles it; gated live events are
drained in order before the gate reopens. A direct-PDS job keeps its durable
cancel/policy commit check, and an external repair interrupted by restart drains
captured live events then records `incomplete` rather than completion. Operators
retry incomplete/failure repair outcomes through the repository recovery job
path (`POST /hypercerts/v1/jobs` for the admitted PDS and DID set).

Coverage acquisition reports `retry_waiting` only for a pending job whose
matching execution snapshot is waiting. Ready queued and running work report
`running`; terminal outcomes take precedence over retained retry rows. Optional
acquisition diagnostics `retryAt`, `pdsCooldownUntil`, and `waitReason`
(`repository_retry` or `pds_cooldown`) describe recorded waits, with
`retryAction: automatic_retry`. Missing deadlines remain absent. Execution state
and its existing diagnostics on job list/detail responses are unchanged.

`GET /jobs`, `GET /jobs/{id}` and the `job` in
`GET /jobs/{id}/repositories` (and the job returned by job writes) carry the same
`acquisition` object as coverage, derived from that job. A `null` count is not
recorded and is distinct from a measured zero. `unresolved` includes work not yet
scanned, so it is not a failure count.

Coverage captures source revisions, policy, job history and durable retry evidence
at one manager-serialized boundary, then derives acquisition and aggregate before
pagination. Classified listing failures take precedence over generic compatibility
error codes. Acquisition `lastProgressAt` is the latest nonzero durable job or
acquisition checkpoint date, never creation, read or failure time. Legacy jobs
without attribution retain null acquisition counters even when a progress date
is available. History and live evidence remain unknown.

## Completion semantics

A completed job identifies the exact admitted PDS origin and policy revision
whose selected **current repository state** reached its durable boundary.
Completion does not establish historical creates, deletes or superseded values.
Those values are unavailable before the boundary, during an interruption, or
beyond raw retention, and must never be inferred from a current snapshot.

An unavailable source, changed DID hosting, stale snapshot or repository input
limit produces explicit incomplete coverage. Malformed or unverifiable input
fails. Neither result is completion. Cancellation and policy/source changes must
not allow obsolete work to report success.

Jobs report only `current_state` coverage. They never claim historical event
completeness or PDS attribution outside the completed snapshot boundary.

## Acceptance mapping

| Action or terminal outcome | Required evidence owner |
| --- | --- |
| Quiet/new admitted PDS reaches selected current state | [TECH-596](https://linear.app/hypercerts/issue/TECH-596/backfill-record-collections-for-a-pds) |
| Disabled source prevents pending/active job work | [TECH-637](https://linear.app/hypercerts/issue/TECH-637/persist-cross-service-recovery-receipts-for-admitted-pdss) and [TECH-596](https://linear.app/hypercerts/issue/TECH-596/backfill-record-collections-for-a-pds) |
| Adding a collection reconciles each enabled source | [TECH-596](https://linear.app/hypercerts/issue/TECH-596/backfill-record-collections-for-a-pds) |
| Policy/source changes cancel obsolete work; removal preserves archive | [TECH-596](https://linear.app/hypercerts/issue/TECH-596/backfill-record-collections-for-a-pds) |
| Crash, retry, receipt and checkpoint handling | [TECH-596](https://linear.app/hypercerts/issue/TECH-596/backfill-record-collections-for-a-pds) |
| Complete/incomplete/failed coverage wording | [TECH-597](https://linear.app/hypercerts/issue/TECH-597/expose-jetstream-backfill-progress-and-coverage) |
| Real-process direct-PDS verification/restart matrix | [TECH-634](https://linear.app/hypercerts/issue/TECH-634/unify-jetstream-acquisition-verification-and-durability-fault-coverage), `./tests/acceptance/run T15-core` |

`GET /hypercerts/v1/snapshot-rejections` accepts the normal private bearer
credential, optional repeated `pds` filters, `limit` (1–200), and an opaque
`after` cursor. It retains the most recent 1,000 rejections across all sources;
older rejections are evicted by rejection time (with a deterministic stored-key
tie-breaker). It returns only bounded non-payload rejection metadata:
origin, policy revision, DID, listed revision, rejection kind/code and timestamp.
It must not expose CAR bytes, records, repository tokens, or durable storage
keys. A permanent direct-PDS snapshot rejection is not inventory progress; it
survives restart and the job remains failed until an operator retry reaches a
changed or valid input.

`T15-core` is the real-process acceptance evidence owner for the current direct
PDS matrix. It authenticates and polls the private control `GET /policy` before
control calls, including retry phases after each Jetstream restart; it does not
use a public root-route response as readiness. It adds the source, proves a
selected record reaches the archive, injects targeted transient PLC-DID and
PDS-listRepos 5xx responses, and records bounded non-payload proxy hit evidence
for each configured route. It then substitutes the target DID signing key to
prove one durable non-payload rejection and no archive materialization. Archive
client output is temporary for the assertion and is deleted; retained archive
evidence is sanitized coordinates/count only. The runner also retains the base
revision and an executed-tree dirty manifest containing paths/statuses and
content digests, not source content, credentials, or payloads. Retained
per-phase artifacts are evidence of a run, not a claim that a run passed unless
the command exit/result says so.

The job reader accepts older persisted JSON which contains fields no longer
emitted by the control API. [TECH-635](https://linear.app/hypercerts/issue/TECH-635/validate-rainbow-raw-stream-recovery-and-retention)
owns complete-topology recovery evidence.
