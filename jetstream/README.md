# Hypercerts Jetstream v2

This directory is the Hypercerts-owned runtime copy of Jetstream v2. It reads
the raw `com.atproto.sync.subscribeRepos` stream published by the Relay and
serves Jetstream's archive, replay, and live-subscription interfaces. It is a
separate Go module so its dependency graph and release cadence remain isolated
from the Indigo module at this repository root.

## Provenance and maintenance

The initial runtime closure was copied from
[`bluesky-social/jetstream`](https://github.com/bluesky-social/jetstream) at
commit `9a30defd224e9058814a7d6ce8d9e4fc48d5493c` (2026-08-14). It includes the
command, archive format, XRPC API, runtime internals, generated lexicons, and
the tests required to build and exercise them. Repository metadata, examples,
design notes, and unrelated development tooling were deliberately not copied.

This is not an Indigo upstream subtree and `scripts/apply-upstream-update.sh`
does not update it. Before taking an upstream Jetstream change, compare the
specific files against the recorded commit, preserve Hypercerts-owned changes,
update this provenance section, and run the Jetstream test suite. The copied
code retains its upstream module path and dual MIT/Apache-2.0 license; see
`LICENSE-MIT`, `LICENSE-APACHE`, and `LICENSE-DUAL`.

The current applied revision is `.hypercerts/jetstream-upstream-base`; the initial
revision above remains the provenance of the import. The exact copied upstream
paths are in `.hypercerts/jetstream-upstream-paths`. New upstream dependencies or
paths need an explicit maintainer review and allowlist update.

hypercerts has hand-ported individual upstream Jetstream commits onto the
recorded base rather than advancing it through the script; the base pointer still
names the revision the copied closure was taken from, and the ported commits are
noted where they land: `3f562de` and `3b2e5b2` (per-DID verifier resync budget,
TECH-1011) and `63415ac` (syncstate committed-chain cache, TECH-1011, with cloned
cache keys after alluvium `4a1b98d` — not an upstream commit), plus missing-block
repo repair for the failed-repo retry path after alluvium `c103e90`. Ported hunks
carry `// hypercerts:` markers; `scripts/jetstream-upstream.py` reports marked
*files* (not individual hunks), and a clean three-way apply does not by
itself prove every port was preserved, so manual review of ported changes
remains required during an update.

For an update, create a dated review branch from current `main`, then run:

```bash
git fetch https://github.com/bluesky-social/jetstream.git main
python3 scripts/jetstream-upstream.py FETCH_HEAD
python3 scripts/jetstream-upstream.py FETCH_HEAD --apply
./scripts/verify-jetstream.sh
git diff --cached --check
```

The script reports affected Hypercerts markers and applies only the recorded
closure under `jetstream/`. It stops at conflicts without advancing the baseline;
a maintainer must resolve each conflict and explicitly update the baseline after
resolution. Never auto-resolve conflicts or merge an upstream branch into `main`.
The weekly `Check Jetstream upstream` workflow opens a review PR after verification;
only a human may merge it. Verification includes the full module suite, vet, build,
stress lifecycle oracle, and restart oracle checks. The Indigo remote and update
script remain independent. See [deployment source and build contexts](../docs/deployment.md).

## Operation

Build and test from this directory:

```bash
go test ./...
go build ./cmd/jetstream
```

Run it behind the owned Relay using a persistent, Jetstream-owned data path:

```bash
JETSTREAM_RELAY_URL=http://relay:2470 \
JETSTREAM_DATA_DIR=/data/jetstream \
go run ./cmd/jetstream serve
```

For the Relay → Rainbow → Jetstream topology, set `JETSTREAM_RELAY_URL` to
Rainbow's HTTP base URL. Rainbow serves the raw subscription and proxies the
Relay sync APIs. Direct Relay access remains supported when Rainbow is omitted.
Jetstream owns archive materialization, retention, replay, direct-PDS backfill,
and its own durable state. Back up the Jetstream data directory as one unit. It is not
safe to combine it with Relay's database or event-store backup.

`Dockerfile` builds this module with `docker build -f jetstream/Dockerfile
jetstream`. It does not publish a service or make a deployment decision.

### Live ingestion reconnects and pacing

The live consumer retries an upstream dial that the Relay or its proxy rejects
with HTTP 408, 425, 429 or any 5xx. It backs off and resumes from the same
cursor. These rejections are expected while the Relay restarts. Each retry logs
`upstream dial rejected; retrying`, and each successful connection logs
`upstream connected` with the resume cursor. Other HTTP rejections, such as a
wrong URL, end the stream. The process then exits with an `upstream stream ended
unexpectedly` error so its supervisor restarts it, instead of running without
ingestion. Watch `jetstream_livestream_upstream_connects_total` and
`jetstream_livestream_upstream_transient_dial_rejections_total` alongside the
reconnect counter.

Upstream reads are paced, and verification is sized, so catching up after a
restart does not overflow the per-account verify queue:

| Flag | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--live-verify-parallelism` | `JETSTREAM_LIVE_VERIFY_PARALLELISM` | 128 | Verification workers. Each account's verify queue holds twice this many events. `1` gives strict ordering with an unbounded queue and full backpressure. |
| `--live-upstream-read-rate` | `JETSTREAM_LIVE_UPSTREAM_READ_RATE` | 500 | Maximum upstream frames read per second. `0` disables pacing. |
| `--live-upstream-read-burst` | `JETSTREAM_LIVE_UPSTREAM_READ_BURST` | 0 | Frames read without waiting. `0` uses the verify parallelism. |
| `--resync-interval` | `JETSTREAM_RESYNC_INTERVAL` | `10m` | Minimum interval between full-repo resyncs per DID (`0` uses the default; negative rejected at startup). With collection selection on, the repair scheduler enforces it across note deletion/recreation with a durable per-DID last-attempt record and floors retry backoff by it unless `--unlimited-resyncs` is set; with selection off, refused resyncs are counted in `jetstream_verifier_resyncs_throttled_total`. |

Pacing bounds catch-up speed. At 500 frames per second, a backlog of one million
Relay events takes about 35 minutes to replay. Raise the rate if the Relay's
sustained event rate approaches it; `jetstream_livestream_verify_queue_dropped_events_total`
shows whether the queue still overflows. A dropped event still books repository
recovery, as described below.

Verification failures are logged once per account and failure class each minute.
Later failures in that minute are counted and reported in one `verification
failures repeated` line with the count and the last error. With collection
selection off, a resyncing account reports a failure for every commit it
buffers. The `jetstream_verifier_failures_total` metric still counts every
failure.

Failed-repo retries also repair repositories whose `getRepo` CAR omits up to 32
record blocks that the serving PDS confirms absent (`RecordNotFound` from
`com.atproto.repo.getRecord`): those records are omitted from the replacement
(counted in `jetstream_ingest_dropped_events_total{source="backfill",reason="record_unserved"}`),
reconciliation removes stale archived rows, and the DID's chain state advances to
the fetched commit. Repos missing interior MST nodes, more than 32 record blocks,
or records the PDS still serves remain retryable. Known base limitation with
collection selection off: `atmos v0.3.6` owns the live verifier resync walk
internally without a resync-apply hook, so a repo that loses a record block only
during live ingestion stays bounded to one download per `--resync-interval`
rather than auto-repaired; direct-PDS backfill jobs
(`internal/hypercerts/jobs/pds.go`) likewise retain strict completeness checks.
With collection selection on, live repair downloads use direct `getRepo`
fetches; a repo missing an interior or record block fails as `resync_failed`,
backs off, and is never abandoned by that path.

### Bounded per-DID repair pipeline

With collection selection on, repair is note-first: a repository that fails
verification or sends a full-repo `#sync` books a small durable repair note
(`hypercerts/repair/need/<did-hash>`) before the live cursor can pass the event.
The live consumer never waits for downloads, repair jobs, stage space, or inbox
space.

- **Verification and `#sync`:** the coordinator-mode verifier runs `PolicyError`.
  Chain/inversion failures call `RequireRepair` with the failing commit rev;
  `#sync` is intercepted at the verifier's `getRepo` transport and books a note
  with `afterRev` equal to the current chain rev. A failed note write sets a
  sticky latch that stops ingestion without advancing the cursor past the event.
  Notes hold no payloads and are not capped.
- **Fetch pool:** a steady-state `FetchScheduler` (separate from publish
  workers) picks due notes with never-tried notes first, then retries in
  due-time order (creation time breaks ties), one fetch per DID, and skips
  DIDs with an active gate. It downloads `getRepo` directly through a plain
  sync client (not the verifier's intercepting transport), validates the
  commit DID, rev, data root, and signature against the same identity
  directory, and checks `requiredRev`/`afterRev` only against the note. It
  never reads or advances live verifier chain state during the download, so
  live commits arriving while a repo downloads cannot make the fetch stale;
  publish keeps newer rows and ratchets chain state forward. Failed fetches
  back off durably with exponential delay (30s doubling to 1h plus jitter,
  floored by `--resync-interval` unless `--unlimited-resyncs` is set, so the
  default early retries wait 10m; 6h for `repo_deactivated`,
  `repo_suspended`, `repo_takendown`, `repo_not_found`, `account_inactive`, or
  a bad commit signature). A gated account event reporting `deleted` drops the
  note immediately; three consecutive `repo_not_found` fetch failures
  (`FetchHardFailureAbandonLimit`) also abandon it. Temporary account/repo
  states and signature failures stay on the 6h retry and are not abandoned;
  transient failures reset the abandonment streak and never abandon a note.
  Abandonment is logged with DID and code and counted in the in-memory
  `jetstream_repair_abandoned_total{reason=...}`. Per-DID `ResyncInterval` is
  enforced here across note deletion/recreation by a durable last-attempt
  record (pruned after the interval), survives restart, and is bypassed by
  `--unlimited-resyncs`. `--resync-workers` (default `4`, max `32`) sizes this
  pool.
- **Stage and publish:** selected operations from the fetched repo are staged
  under `<DataDir>/repair/stage/` in SHA-256-checked blobs whose temp file and
  parent directory are fsynced before metadata commits. Staging re-projects the
  retained ops under the current policy, so unselected payloads (including
  deletes) never enter the job, inbox, stage files, logs, status, or metrics.
  Publish workers write replacement/delete rows in bounded chunks, then commit
  final rows, per-collection boundaries, promoted chain state, and (for repair
  fetches) one scoped `KindSync` marker in one durable batch. No-op cuts write
  nothing. A note is cleared only when a note-driven job reaches `PhaseComplete`
  with a snapshot rev satisfying `requiredRev`/`afterRev` and the note token is
  unchanged; otherwise the note stays and is rescheduled.
- **Gated live events:** while a DID has an active repair job, its validated
  live events are captured in an ordered durable inbox instead of the main
  archive; unrelated DIDs continue normally. A gated commit that does not fit
  its per-DID inbox budget is not archived: the live consumer books a note at
  that commit's rev and skips later commits for that gate until it closes.
  Account and identity events are always captured, even over the inbox limits.
  A skipped commit's chain state is not promoted past the skipped rev. Drain
  applies newer commits and chain state atomically with inbox deletion, applies
  account/identity rows atomically with their replay ratchets and hosting state
  (a failed append leaves no applied state ahead of the archive), reconciles
  gated syncs, and revalidates policy under the admission token.
- **Failure semantics:** every non-complete job leaves or creates a note
  covering its failed snapshot/discarded revs. Publish and drain worker errors
  retry durably with bounded backoff (5 attempts at 30s/1m/2m/4m, surviving
  restart). If retries are exhausted, account and identity inbox records are
  applied in order first; the job stays active with capped backoff until they
  are applied and never terminalizes or lets orphan cleanup delete them. Only
  commit/sync records are discarded, the note is raised to the highest
  discarded rev, and the job then ends `incomplete`
  (`publish_failed` or `worker_error`) with the note left. A `publish_failed`
  job keeps its checksummed stage blob for operator recovery until a newer job
  replaces that DID's job record or the terminal job is pruned (either removes
  the blob). `stage_oversize` and
  other deterministic terminal failures leave the note due after 6h
  (`FetchHardDelay`) and log DID + code at a bounded rate. Failed-repo retries
  and direct-PDS jobs share the per-DID gate; external jobs that fail without
  skipped or discarded events rely on their own retry path instead of creating
  a note.
- **Startup and roll-forward:** startup verifies referenced blob checksums,
  cleans temp/orphan blobs and empty inbox directories, restores active jobs and
  gates, resumes staged jobs, creates missing notes for terminal non-complete
  jobs, and drains leftover inbox records under terminal jobs. Leftover
  account/identity inbox records at or below the applied-seq ratchet are
  dropped; leftover commit/sync records older than the newest archived row for
  the DID are discarded with a due `roll_forward` note at the archived rev so
  newer archived state is never overwritten.

Durable repair publication and gated live capture are bounded:

| Flag | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--resync-workers` | `JETSTREAM_RESYNC_WORKERS` | `4` (max `32`) | Repair fetch worker pool size when collection selection is on. Lower values use less memory; selection-off ingestion keeps atmos's fixed 32 async resync workers. |
| `--resync-timeout` | `JETSTREAM_RESYNC_TIMEOUT` | `2m` (range `1s`..`10m`) | Wall-clock ceiling for one coordinator-mode full-repo repair fetch (selection-off keeps atmos's 5m default). |
| `--repair-max-active-jobs` | `JETSTREAM_REPAIR_MAX_ACTIVE_JOBS` | `64` | Maximum non-terminal durable repair jobs across DIDs, including draining jobs. |
| `--repair-max-stage-bytes` | `JETSTREAM_REPAIR_MAX_STAGE_BYTES` | `32 MiB` | Global staged selected-byte budget (and per-job cap). |
| `--repair-max-inbox-rows` | `JETSTREAM_REPAIR_MAX_INBOX_ROWS` | `4096` | Per-DID gated inbox row budget; an event with no selected rows counts as one row. |
| `--repair-max-inbox-bytes` | `JETSTREAM_REPAIR_MAX_INBOX_BYTES` | `16 MiB` | Per-DID gated inbox payload-byte budget. |
| `--repair-chunk-rows` | `JETSTREAM_REPAIR_CHUNK_ROWS` | `128` | Replacement rows published per short writer-lock chunk. |

Zero uses the default; invalid negative/out-of-range values are rejected at
startup. Publish workers default to two globally and one per known host;
fetch workers run in their own pool so downloads or budget waits do not starve
publication. Repair admission waits on the job or stage-byte budget log a
bounded warning and increment `jetstream_repair_backpressure_total`; live
ingestion never waits. Oversize selected replacements end the job as explicit
`incomplete` (`stage_oversize`) with no boundary or rows published.

Each repair job prepares a coherent archive cut, computes missing selected
deletes, and publishes replacement/delete rows in bounded chunks while
releasing writer locks between chunks so unrelated live writes proceed. A
retry after a failed final metadata commit observes any prior marker row and
persisted boundary, so it does not emit the marker or rows twice and re-stages
the final chain-state advance in the retried durable batch. Policy revision
changes before any chunk writes and with the same collection set are
reprepared under the new revision; a different collection set, or a policy
change after any chunk is durable, ends the job `incomplete`
(`policy_changed`) and requests repository recovery under the new policy.
Promotion-blocked DIDs without chain data or unblock authorization end
`incomplete` (`chain_blocked`) before publishing rows; a gated valid sync lifts
a promotion block only when its durable chain-state advance commits in the same
final batch.

After publication the worker drains the per-DID inbox in order. Commit records
at or below the snapshot revision are dropped only when that snapshot is
durable (a failed or interrupted external job applies them instead); newer commits append their
selected rows and advance durable chain state in the same atomic durable batch
as inbox-record deletion. Account and identity records preserve replay-ratchet
ordering and hosting state; a gated sync record is reconciled as a scoped
snapshot replacement. Drain revalidates the current policy through the
admission token: commit rows are reprojected to the current collection set and
a gated sync whose captured collection set no longer matches ends the job
explicitly (`policy_changed`). A crash during drain resumes without duplicate
rows or lost records: record deletion, rows, chain state, and attribution share
one synced Pebble batch, and a retry after a segment flush whose Pebble commit
failed checks the archive cut for already-durable rows before re-appending.
A drain pass scans the DID's archive cut once and reuses that view across
records (refreshing it after writes), and batches consecutive simple commit
records into one writer append/final batch instead of one tiny block per
record. Inbox drain terminates only while holding the coordinator lock with no
remaining records or active inbox writers.

Failed-repo retries and direct-PDS jobs acquire the same per-DID gate before
reconciling. Retry jobs stage their already-projected selected rows through the
coordinator; PDS jobs keep the existing `ApplyContext` commit check around the
synchronous reconcile, then drain the inbox before reopening the gate. An
interrupted external job is recovered as `incomplete` after draining its inbox.
Operators retry incomplete/failure repairs through the existing repository
recovery path (`POST /hypercerts/v1/jobs` with the repository's PDS and DIDs).
Private repair metrics expose `jetstream_repair_needs`,
`jetstream_repair_oldest_need_age_seconds`,
`jetstream_repair_abandoned_total` (process-local counter reset on restart,
labeled by last failure code or `account_deleted`; use Prometheus `increase()`
or the `repair: abandoned durable repair note` log line), and
`jetstream_repair_parked_needs{reason=...}` (notes with a recorded `lastError`,
covering 6h parked retries and deterministic failures), plus queue depth/oldest
age, active gates, inbox rows/bytes, stage bytes, chunk/publish progress,
completions, bounded failure reasons, policy changes, backpressure waits, and
recovered/stale jobs (refreshed periodically and on status reads); labels are
bounded and payload-free.

### Rollback and roll-forward

Before rolling back to v0.13.0, drain repair work to zero. There is no repair
panel on the status page; scrape `/metrics` and confirm all of these are zero:
`jetstream_repair_needs`, `jetstream_repair_queue_depth`,
`jetstream_repair_active_gates`, `jetstream_repair_inbox_rows`,
`jetstream_repair_inbox_bytes`, and `jetstream_repair_stage_bytes`. Then stop
the service and roll back the image.

Some notes cannot drain to zero without operator action:
`jetstream_repair_parked_needs{reason=...}` shows durable notes by their last
failure code. A `stage_oversize` note stays parked until
`--repair-max-stage-bytes` is raised enough for the selected replacement;
temporary account/repo states (`repo_deactivated`, `repo_suspended`,
`repo_takendown`, `account_inactive`) and bad commit signatures stay parked on
6h retries until the source/account/key is fixed; transient failures
(`resync_failed`, `invalid_repo`, `timeout`, `rate_limited`) retry forever;
only repeated `repo_not_found` (three failures over about 12h) and a gated
`deleted` account event abandon a note. If a note will not clear, fix the
source or budget before rollback. If rollback must proceed anyway, record the
affected DIDs and reasons from the logs first: they become explicit unrepaired
holes, and v0.13.0 ignores the note keys and will not detect them because the
DID's chain state may already be past the failed commit.

`jetstream_repair_abandoned_total` is an in-memory counter that resets on
restart, so check Prometheus `increase()` since the upgrade or the
`repair: abandoned durable repair note` log lines (which include DID and code)
for abandoned holes such as deleted accounts or repeated not-found repos.

v0.13.0 ignores the `hypercerts/repair/*` keys and `<data>/repair/`. Notes and
any leftover jobs/inbox files remain on disk. v0.13.0 does not process
inbox-captured account, identity, or commit events, so rolling back before the
drain leaves those events pending rather than archived by v0.13.0.

Rolling forward to this version preserves newer v0.13.0 archive state: queued
account/identity inbox records at or below the durable applied-seq ratchet are
dropped, and queued commit/sync records older than the newest archived row for
the DID are discarded with a `roll_forward` repair note at the archived rev so
the next repair covers any missing state. Staged jobs still use the writer's
snapshot merge, so newer v0.13.0 rows win over older replacement rows.

Known limits: repair fetches still materialize one full repository per active
repair fetch worker (up to `--resync-workers`; selection-off uses atmos's fixed
32-worker async pool) in process memory before staging; the deferred upstream
hook would remove that residual limit. Repair publishes selected current-state
replacements; it does not reconstruct historical event gaps outside the
selected replacement scope. With collection selection off, atmos keeps its
legacy `PolicyResync` inline async path, fixed 32-worker pool, and default 5m
resync timeout, and no durable notes/inbox are used. The initial bootstrap-time
live consumer uses the same coordinator-mode `PolicyError` verifier and books
durable notes through the repair booking dependency, but it does not run inbox
capture or the repair fetch scheduler; bootstrap backfill owns repository
materialization, and notes booked during bootstrap are fetched once steady
state starts. Steady-state live ingest, failed-repo retry, and direct-PDS jobs
use the full repair pipeline. The repair benchmark measures only the
selected-row projection boundary, not end-to-end staging/publish/drain or
per-worker full-repo memory/network cost.

## Hypercerts policy work

`serve` opens a durable global exact-NSID policy before ingestion. On a new data
directory, revision 1 defaults to the bundled Hypercerts/Certified record collections
from `hypercerts-org/hypercerts-lexicon`. Only `record` lexicons under
`org.hypercerts.*` and `app.certified.*` are included; shared definitions, permission
sets and object types are excluded. This is an exact list, not a wildcard policy.

Set `JETSTREAM_DISABLE_COLLECTION_SEED=true` (or `--disable-collection-seed`) to
start with no collections. An explicitly supplied `JETSTREAM_COLLECTIONS` (or
`--collections`) replaces the seed, even when seeding is disabled. An explicitly
empty list stores no record payloads; prefixes and malformed NSIDs are rejected.
Restart restores the persisted revision, including an intentionally empty list.
Startup environment changes and updated bundled seeds do not overwrite saved
policy. Existing deployments must use the administration Collections screen to
change their saved policy; changes schedule backfills for enabled sources.

The seed is compiled into the image; startup does not need a checkout, GitHub
access or schema downloads. Its exact list and source commit are recorded in
`internal/hypercerts/selection/defaults.go`. To update it from a clean lexicon
checkout, run from the repository root:

```sh
python3 scripts/update-collection-seed.py /path/to/hypercerts-lexicon
```

Review the generated record-NSID diff and source revision, then run the Jetstream
tests. Updating the bundle affects only newly initialized policies.

`go test ./internal/jetstreamd -run '^TestHypercertsIndigoArchiveRestartAndLive$'`
checks the owned Indigo Relay's disk event manager and real `subscribeRepos`
handler, the Jetstream archive across restart, and a public client that replays
the archive, continues live, and reconnects from its saved cursor. It builds the
loopback-only `tests/jetstream-source` fixture from the parent Go module and uses
disposable state. The fixture injects signed PDS frames at Relay's admitted-event
boundary; PDS admission and Relay validation have their own Relay tests.

The acquisition writers enforce the same policy on bootstrap segments, temporary
bootstrap live segments, steady-state live commits, failed-repository retries,
and sync replacement rows, before segment or readable-log writes. Selected deletes
and required identity/account/sync markers are retained. Filtered-only commits
still advance the durable source/verifier boundary. Snapshot reconciliation and
retry preparation capture a policy revision lease instead of holding the global
admission token; the short commit revalidates that revision and requeues if
policy adoption advanced it. Managed bootstrap `HandleRepo` still holds its
admission callback across projection because it emits multi-batch
snapshot-provenance rows without a reconcile plan. Archive merging and compaction
do not apply the current acquisition policy to previously retained rows.

### Selected `subscribeEvents` contract

Clients may opt into `hypercerts-selected-v1` with the `contract` query parameter
on `network.bsky.jetstream.subscribeEvents`. The selector is validated before
WebSocket upgrade; ordinary clients that omit it retain the upstream v2 event
shape. Selected clients receive `SelectedFeed` and ordered `PolicyAdopted` info
frames, plus per-event stream, policy and provenance metadata. A selected `#sync`
frame carries its DID, revision and exact admitted collection scope with
`reconciliationRequired: true`; its upstream CAR blocks and unselected operation
payloads are never sent. Identity and account lifecycle markers remain available
for selected DIDs and identity refresh must not be treated as account deletion.

The first capability frame is truthful materialized history only: no original
history boundary or complete-coverage claim. Selected `streamId` and numeric
`cursor` resume coordinates must be supplied together, and selected cursors are
validated without timestamp heuristics. See the
[Selected Stream Contract v1](../docs/contracts/selected-stream-v1.md) for the
wire fields and stable negotiation/replay errors.

For selected-stream consumers upgrading an existing archive, the advertised
`replayFloor` excludes the region before the first durably attributed event,
not the first policy-history entry (which can predate attribution). The capability
frame reports that region as a `legacy-scope-unknown` gap. Until attribution
activates, selected replay is unavailable and `replayFloor` is null; an existing
legacy archive is disclosed as a gap through its durable tip. An empty archive
has no legacy gap. Live-only subscription remains available in both cases. A
selected cursor in that region is rejected before WebSocket upgrade with
`ReplayUnavailable`, even when a DID or collection filter would hide its rows.
Legacy syncs have no recoverable exact policy scope, so the server cannot safely
represent them under this contract. Consumers must explicitly reconcile their
selected state before starting at the advertised floor or choosing live-only
subscription; the boundary is not evidence that reconciliation is complete.
Ordinary subscriptions and archive downloads keep their existing legacy access.

This boundary concerns Jetstream record materialization. Raw Relay/Rainbow data
and transient full-repository CAR downloads can contain excluded records; this
does not promise their absence from upstream storage or transient input buffers.
The internal embedding API retains upstream behavior unless `CollectionSelection`
is enabled; the production `serve` command always enables it.

With selection enabled, a known upstream continuity loss — an upstream
`OutdatedCursor` notice or a relay sequence gap — is logged at error level and
recorded durably, then skipped so ingestion continues. Readiness, established
subscriptions and restart are unaffected. The recorded loss is reported again on
the next start, and recovery follows `docs/upgrade-restore.md`. Selected replay
cannot recover raw events that were never acquired, so consumer reconciliation
cannot assume that missing upstream history is recoverable.

## Scoped PDS backfill jobs

Relay sends durable source lifecycle handoffs using `JETSTREAM_CONTROL_URL` and
`JETSTREAM_CONTROL_TOKEN`, configured together on the Relay process. When both
are absent, handoff delivery is disabled and the Relay retains queued rows. If
exactly one is absent, Relay fails startup. The
Relay's outbound `JETSTREAM_CONTROL_TOKEN` is distinct from Jetstream's
`JETSTREAM_CONTROL_TOKEN_FILE`, which supplies the inbound private API credential.

On a new data directory, `JETSTREAM_PDS_SOURCES` (or `--pds-sources`) initializes
explicit direct-PDS origins, separated by commas. HTTPS is required except for
loopback fixtures. These are Jetstream acquisition targets; admitting a PDS into
the raw Relay remains a separate Relay operation. Persisted sources override the
startup list, so a removed source is not silently re-enabled after restart.

Adding a source schedules its current collection policy immediately, including
for a quiet PDS. Changing the enabled collection list atomically records the next
policy revision, cancels older pending/running work, and schedules each enabled
source. Backfill and quota-recovery requests, cancellation, and retry use durable
job IDs scoped to the exact origin and policy revision. Removal cancels that
source's work without purging archived rows or enrolling a migration destination.

Jobs enumerate repositories directly from the named PDS, verify signed snapshots
against the DID identity, and reconcile only selected collections. Missing selected
records produce per-record deletes; another collection is not replaced by a
DID-wide tombstone. Managed steady-state whole-repository live/retry syncs use scoped record
replacements and deletes instead of a DID-wide sync tombstone. Bootstrap syncs
persist their admitted collections and verified present-record paths; merging
reconciles missing records against the destination archive, not only the temporary
live archive. Compaction retains this scoped lifecycle marker without deleting its
replacement rows or unrelated collections. Ordinary unmanaged whole-repository
syncs retain their DID-wide tombstone behavior. This preserves newer collection
snapshots across delayed sync delivery.
Inactive account events block stale snapshot publication. Archive writes and
per-collection revision boundaries are synced before repository progress is
acknowledged. Delayed older live/retry rows cannot overwrite a completed
snapshot; newer live rows win. Restart resumes a running job from its persisted
page and repository progress. A crash before progress acknowledgment may replay
work safely. Relay-owned desired-state changes are handed off through its durable
source queue; Jetstream accepts each PDS lifecycle revision independently of the
current collection-policy revision and deduplicates retries against that durable
acceptance. Thus a lost POST acknowledgment remains safe across policy changes and
Jetstream restarts. Relay removes a queued handoff only after a validated 202
acceptance body for an enable (PDS, source revision, pending state, policy
revision, and job identity) or an explicit 204 removal acknowledgment. Redirects,
malformed or mismatched 2xx responses, and transport failures remain pending and
are retried with backoff. A disable received before any enable leaves a durable
tombstone; only a newer explicit enable can revive that PDS. Keep Jetstream's
data directory persistent: losing it discards both the accepted lifecycle state
and its fences, so Relay's durable queue may be replayed but cannot reconstruct
older accepted policy history without operator reconciliation.

### Repository recovery after verify-queue loss

For operators investigating verify-queue overflow, Jetstream batches shed DIDs
in memory before booking repository-scoped recovery. Observations remain volatile
until booking succeeds: process loss, unresolved PDS attribution, or the bounded
4,096-DID memory queue can lose an unbooked observation. Check recovery warnings;
a live cursor alone does not prove those gaps have been repaired. A failed
identity lookup is retried on each flush for about five minutes (60 attempts)
and then dropped with an `identity lookup kept failing` warning naming the DID;
an identity with no PDS endpoint or an unsupported DID method is dropped at once.

A booking for a PDS that is not an admitted source is rejected and not retried,
because it cannot succeed until an operator acts. Admitting the source later does
not book that work. The `booking repository recovery failed` warning names the
PDS and the number of DIDs; the overflow warnings that precede it name each DID.
After admitting the source, request recovery for those DIDs with `POST /jobs`.

Successful booking durably accepts every DID in the request. The job manager
allows at most one active recovery owner and one followup flag per DID, across
all PDS origins. Unclaimed jobs absorb observations at the exact source revision,
PDS and collection-policy revision. First claim durably seals the scope; later
observations set a followup flag rather than extending that frozen inventory.
Yields and restarts retain both the seal and followup intent. Completion, failure,
or incomplete input atomically promotes flagged DIDs to fresh successor work.
Repeated observations do not create a job per flush. Recovery snapshots establish
current state, not historical event completeness, and do not clear Relay's
source-wide recovery requirement.

Requests and individual job scopes are limited to 4,096 DIDs of at most 512
characters each, with a global limit of 4,096 actively owned DIDs. A request needing new admissions beyond that global
limit is rejected in full; updates to already owned DIDs still succeed. Ownership
at another source/PDS/policy coordinate is retryable, not silently reassigned.
Both rejections return 409 `state_conflict` from `POST /jobs` and persist nothing.
A mixed request returns the lexicographically smallest participating job ID as its
representative, not a complete list of owners. Its nonempty idempotency receipt
keeps that original representative even after successor promotion; replay adds no
work.

For operators retrying recovery jobs, an unavailable latest revision no longer
blocks healthy repositories from reconciling. Successful discoveries and failed
DIDs are durable across restart. The inventory remains incomplete until every
scoped DID has a revision; after repository retries finish, missing discoveries
leave the job `incomplete` with `recovery_revision_unavailable`. Each pass that
fails to discover a revision emits one `repository recovery revision discovery
failed` warning with the job ID, the `getLatestCommit` stage, the number of DIDs
that failed, and the bounded cause category and DID of the most recent one. A
later pass does not repeat it, because it skips those DIDs. Retry the job with
`POST /hypercerts/v1/jobs/{id}/retry` after restoring PDS availability. This clears
discovery failures for the new attempt without discarding valid inventory or
completed reconciliation. Automatic repository retries still respect their delay
and the PDS cooldown; they do not repeatedly retry unavailable discovery DIDs.

Explicit cancellation discards followups. Source removal, source-revision advance,
and policy changes atomically invalidate stale recovery intent. Manual retry
conflicts while any DID in the requested job has another active recovery owner.
On upgrade, legacy recovery scopes are conservatively treated as sealed, even
when pending. Ambiguous duplicate active ownership or oversized legacy active
state stops opening the job store without rewriting it; preserve the data directory
and obtain a reviewed migration rather than editing durable metadata by hand.
Do not downgrade while sealed scopes or followup intent remain in durable state.

Backfill job state is stored per repository, so the listing and completion set
are not held in memory and a checkpoint's write cost does not grow with the PDS.
A large retry backlog still loads its retry rows for the next pass. `hypercerts/backfill-jobs` holds job metadata only.
Each job's counters and cursor live in `hypercerts/backfill-job-progress/<job>`,
each listed repository in `hypercerts/backfill-job-inventory/<job>/<did>` (its
listed revision) and each completed repository in
`hypercerts/backfill-job-completed/<job>/<did>` (its completed revision).

A repository completion writes three small keys (the completed key, the deleted
retry row, the job's progress record). An inventory page writes one key per new
repository plus the progress record. Neither rewrites the job document.
`GET /status` reads counters, never repositories. The final page of a retried
failed job is the exception: it can scan and delete completions the new listing
no longer covers, in proportion to the listing. `listRepos` is requested 1,000
repositories at a time, the lexicon maximum. A repository pass reads the
unresolved inventory one page at a time.

Keys of finished jobs are kept. Each job, including one superseded by a policy
change, retains its per-repository keys: roughly 110-140 MB for a PDS of
650,000 repositories. There is no retention or deletion yet.

The first start after upgrading from a release that kept these in the job
document converts the old state in place: completed repositories, the JSON
inventory values, and any repository checkpoint rows the previous release had
not yet folded into the job document.

- Time: about 8 s for 1 million listed plus 1 million completed repositories,
  measured on a laptop-class CPU with a local SSD. Slower disks take longer.
- Memory: about 1 GB per 2 million such entries, because the old state is read
  into memory.
- Logs: a final `migrated Hypercerts backfill job state to per-repository keys`
  line with the totals.
- Safety: the old state is validated before anything is written, so state that
  Jetstream refuses to open is refused unchanged. The old state is untouched
  until one final synced batch replaces it, so a crash, power loss or failed
  start leaves it to convert again. Both layouts occupy disk until that batch,
  so leave free space on top of the existing state for the converted state: at
  least the per-PDS size above, scaled to your listings, and check `df` before
  upgrading. In a test with 1 million listed plus 1 million completed
  repositories (random DIDs) the data directory peaked 15 MB above its starting
  size and ended 10 MB below it once compaction reclaimed the old state. A write
  that fails for lack of space fails start-up with the old state unchanged;
  free space and start again. If the save right after the commit fails, the new
  layout is already on disk: restart with the upgraded binary.
- One way: an older Jetstream cannot open the converted state. Back up the data
  directory before upgrading, and do not downgrade afterwards.
- Newer state: this release refuses to open job state written by a newer
  Jetstream (a higher `version` in `hypercerts/backfill-jobs`) and changes
  nothing. Restore the backup taken before the newer release first ran, or run
  the newer release.

Coverage is explicitly `current_state`: a PDS snapshot cannot prove historical
event completeness. The private coverage endpoint returns schema v1 scoped to
enabled sources and the current collection-policy revision. Its aggregate covers
every enabled source independent of pagination/filtering. Acquisition selection
uses exact source/policy coordinates and durable acquisition generations; retries
supersede earlier attempts without confusing historical event coverage with
current-state evidence. Successful inventory and repository checkpoints retain
acquisition counts and timestamps only when evidence is available. Job and coverage responses expose optional
`lastProgressAt`, written atomically with a successful inventory or repository
checkpoint. Failed
attempts, claims, reads, failed writes, and repeated no-op inventory checkpoints
do not advance it; older jobs without a recorded date remain unknown. Durable
repository retry JSON exposes optional `failedAt`; a missing legacy date remains
unknown rather than being synthesized.


Coverage acquisition reports `retry_waiting` only for a pending job whose
matching execution snapshot is waiting. Ready queued and running work report
`running`; terminal outcomes take precedence over retained retry rows. Optional
acquisition diagnostics `retryAt`, `pdsCooldownUntil`, and `waitReason`
(`repository_retry` or `pds_cooldown`) describe recorded waits, with
`retryAction: automatic_retry`. Missing deadlines remain absent. Execution state
and its existing diagnostics on job list/detail responses are unchanged.

Coverage captures source revisions, policy, job history and durable retry evidence
at one manager-serialized boundary, then derives acquisition and aggregate before
pagination. Classified listing failures take precedence over generic compatibility
error codes. Acquisition `lastProgressAt` is the latest nonzero durable job or
acquisition checkpoint date, never creation, read or failure time. Legacy jobs
without attribution retain null acquisition counters even when a progress date
is available. History and live evidence remain unknown.

Each `listRepos` page is requested once. A listing timeout, transport error, or
non-success HTTP response leaves the job `incomplete` with the compatibility
`errorCode` `source_unavailable`; the latest classified listing failure is
persisted as `lastFailure`, and the last durable cursor remains available. Listing
failures do not trigger an automatic job retry. After checking PDS availability
and rate limits, retry the same job with
`POST /hypercerts/v1/jobs/{id}/retry`; processing resumes at the saved cursor. A
429 also persists a PDS-origin cooldown derived from `Retry-After` and/or
`RateLimit-Reset`, bounded to 30 minutes. A queued retry waits for that cooldown
to expire.

Direct `getRepo` work automatically retries transient failures for up to three
attempts total. Retryable outcomes include timeouts, transport errors, response
body-read failures, and HTTP 408, 429, and 5xx responses. The delay starts at one
second, doubles between attempts with ±20% jitter, and is capped at 15 minutes;
a valid `Retry-After` or `RateLimit-Reset` deadline can extend the wait, bounded
to 30 minutes. Unavailable work that is not automatically retried, or remains
unavailable after the attempt budget, leaves the job `incomplete`; permanently
invalid or unverifiable input leaves it `failed`. Operators can retry either
status with the same job retry action. Local persistence failures stop the
runtime without acknowledging completion. Each repository's identity checks,
download and verification share a two-minute deadline. Reconciliation
(preparation or commit) does not count against it. A repository that exceeds it
is retried as a timeout.

`lastFailure` contains only `stage`, `category`, optional `httpStatus`, and UTC
`failedAt`. For inventory listing failures, `stage` is `listRepos`; `category`
comes from the existing PDS attempt classifier. It never contains raw error
text, response bodies, headers, or secrets. Authenticated `GET /jobs` and
`GET /jobs/{id}` expose this metadata while retaining `errorCode` as
`source_unavailable`.

Failures emit a warning with the job ID, stage, and bounded cause category; HTTP
status and repository DID are included only when known.

Snapshot and `#sync` reconciliation is two-phase. Preparation captures a short
archive cut (cut sequence, active segment flushed byte range, and pinned
pending/async rows), then scans sealed segments through the manifest/bloom
selector (or the full directory fallback when the selector is unavailable) and
the captured active byte range off-lock. The writer locks, policy admission
token, and segment rewrite lock are not held across scans or directory I/O.
When the manifest/bloom selector is available, sealed segments are read only in
the blocks whose DID filters may contain the repository; a sealed-active
rotation race or stale/invalid selection falls back to decoding the whole
block or file, and an unavailable selector falls back to the full directory
scan. Active/unsealed segments are read by the captured frame-aligned range
rather than under the writer lock. Commit briefly excludes in-place rewrites
(checked against a rewrite epoch and retried if it changed), validates the
captured policy revision under a short admission commit, and appends the
replacement/deletes. The final durable batch carries the final snapshot block's
seq/next, attribution metadata, and per-collection snapshot boundary together.
Multi-block snapshots flush earlier blocks first under normal durability
ordering; a crash before the final batch leaves no boundary and recovery relies
on idempotent retry/rescan.

The snapshot boundary and a live `#sync`'s verifier chain state are not durable
together. The live consumer appends the scoped `#sync` marker (managed mode
only) and promotes the chain state after the snapshot batch returns, so both
reach disk in a later batch. A crash in between leaves the replacement rows and
boundary without them:

- For an upstream `#sync`, the saved Relay cursor has normally not passed the
  event, so the Relay redelivers it and it is reconciled again. If the
  repository fetched for it has moved past the `#sync`'s revision by then, it is
  dropped like any other mismatched `#sync` and left to later recovery.
- A verifier-triggered resync has no Relay sequence and is not redelivered. The
  repository's next commit fails the check against the old chain state and
  triggers another resync. Until then the chain state stays old and the marker
  is missing. A repository with no earlier chain state (possible after a dropped
  `#sync`) is instead accepted as first seen, with no resync.

Rows appended for the same DID after the prepare cut are merged at commit, so newer
live rows still win and stale snapshot rows or deletes are skipped. If policy or the rewrite epoch changes during prepare,
the plan is discarded and rebuilt under a fresh lease/cut; live appends,
`DrainDurability`, and policy adoption only wait for short durable commit
boundaries, never for a long scan. The commit lock order is rewrite guard ->
policy admission token -> writer locks: a snapshot commit waits for an in-place
rewrite before taking the policy token, so policy adoption never waits for
compaction or import. Policy `Adopt` callbacks hold the admission token and
must never acquire writer or segment-rewrite locks; any such acquisition would
invert the rewrite -> policy-token order and can deadlock with a snapshot commit
waiting for a rewrite. Adopt callbacks are expected to update durable metadata
only.

### Repository download concurrency

Each PDS job downloads and verifies several repositories at once. Only one job
runs at a time, so this is also the request concurrency against one PDS.

| Flag | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--pds-job-repo-workers` | `JETSTREAM_PDS_JOB_REPO_WORKERS` | 2 | Repositories one PDS job acquires at once, from 1 to 32. Startup fails outside that range. Set `1` for one request at a time, the behavior before this setting existed. |

The `JETSTREAM_BACKFILL_*` settings size bootstrap backfill only; they do not
apply to PDS jobs.

Each worker can hold one repository of up to 64 MiB in memory while it is
verified, so allow about 64 MiB per worker. Preparation, projection, and
archive scans may overlap across workers; only archive writes/commits, snapshot
boundary commits, and job checkpoints serialize. When archive commit work
dominates, more workers add little.

After an HTTP 429 is recorded, the job starts no further `getRepo` request,
lets downloads already under way finish, and waits for the PDS cooldown. A
worker that was about to send its request while the 429 was being recorded
can still send it. A repository stopped before its request keeps its attempt
budget. It then resumes with half as many
workers (at least one). It adds one worker back after every 64 repositories
completed since the last 429, up to the configured value. This reduction is
held in memory and resets when Jetstream restarts. When a successful `getRepo`
response reports a `RateLimit-Remaining` below twice the current worker count
with a valid `RateLimit-Reset`, the job pauses until one second after that
reset. Unlike a 429,
this pause does not use a repository attempt; job diagnostics report it as
waiting with reason `pds_cooldown`.

While a job runs, `retryingRepos` counts in-flight repositories, so it can show
up to the worker count without any failure. Each job pass logs `direct PDS
backfill pass finished` with completed repositories, elapsed time,
repositories per second and the worker ceiling. At debug level,
`direct PDS backfill pass stages` adds time spent on identity checks,
`getRepo`, reconciliation and checkpoints.

Repository completions commit in batches, so a running job does not pay a disk
sync per repository. A repository is acknowledged as soon as its archive write
succeeds (a success on a repository's last attempt commits at once). The batch
of queued completions commits as one synced write when 256 are queued, one
second after the first was queued, and before the job finishes, is canceled, or
has its source or policy changed. A job is never marked complete, and its
recovery receipt never sent, while a completion is still queued. Job counters
and `/status` count committed repositories only, so they can trail a running job
by about a second (lock contention and commit time can delay it).

If Jetstream is killed or loses power, the repositories still queued are
downloaded again after the restart. Each has one attempt fewer than usual (of
3), because its attempt was recorded before the download. A repository on its
last attempt is not downloaded again: a crash while that attempt is being
committed marks it unresolved. Repeated crashes during one pass can likewise use
up a healthy repository's attempts. Either way the job ends `incomplete` and an
operator can retry it with the job retry action. Completed keys, counters and
acquisition evidence stay exact: they commit together, so nothing is lost or counted twice.

If a batch commit fails, whether it reached disk is unknown, so Jetstream
refuses every write to job state until it is restarted: running repository
passes fail with that error, and so do control requests that change jobs
(cancel, retry, add or remove a source, policy change, recovery). The error
says to check the disk and the logs and restart. The job runner then stops,
which shuts Jetstream down, live ingestion and subscribers included, until it
is restarted. The dropped batch is handled like a crash.

### Public status evidence

The public `/status` page reports current-policy acquisition from the same coherent source, policy and job projection used by private control. It scopes rows to enabled sources and the current policy revision, and reports six nullable job-wide inventory counters: initial inventory, scanned, matching, no-match, unresolved, and attributable records. No-match is a successfully verified scan; a null counter is unknown evidence, not zero. Progress applies to the job inventory as a whole and does not attribute repository counts to individual collections.

Legacy bootstrap aggregates remain a separately labeled observation and cannot establish current-policy acquisition. History and per-source live evidence remain unknown: neither a completed snapshot nor a recent global upstream event proves historical completeness or PDS freshness. Global event observation age is shown independently; a missing or future timestamp has unknown age. The status page does not imply retry ETAs or schedules where durable evidence is unavailable.

A deterministic browser fixture serves the embedded public status template. With the existing Node >=24.18, administration Playwright, and Chromium dependencies available, run from the repository root:

```sh
PUBLIC_STATUS_BROWSER=1 go -C jetstream test ./internal/web -run '^TestPublicStatusBrowserFixture$' -count=1 -v
```

Without the explicit environment flag the same test performs HTTP fixture smoke checks only; it does not claim browser verification.

## Private service interface

Mount a secret file containing a random service credential of at least 32 bytes,
then set `JETSTREAM_CONTROL_TOKEN_FILE=/run/secrets/jetstream-control` and
`JETSTREAM_DEBUG_ADDR=127.0.0.1:6060` (or use the matching CLI flags). The token is
read at startup; rotation requires restart. No credential means no control routes.
A credential without an operations listener is a configuration error. Keep this
listener private: metrics retain their existing access behavior. Profiling is
disabled even when this listener is enabled. For a diagnostic session, explicitly
set `JETSTREAM_ENABLE_PPROF=true` (or `--enable-pprof`); without a private listener
this is a configuration error. The enabled pprof routes are unauthenticated and
must stay on private transport. Restart with the option unset to disable them. The control routes require `Authorization: Bearer <credential>`
and return `Cache-Control: no-store`. Use TLS/private transport between services.
The public listener does not expose the API. This is a service contract for the
separate administration control plane, not the OAuth administration UI.

### Consumer archive keys (opt-in)

`JETSTREAM_ARCHIVE_KEY_AUTH_ENABLED` defaults to `false`. Set it to `true` only
with `JETSTREAM_CONTROL_TOKEN_FILE` and a private `JETSTREAM_DEBUG_ADDR`; startup
rejects the enabled flag without private control access. The flag gates both
archive-key management routes and bearer authentication on
`planSnapshot`, `getSegment`, and `getBlock`. When disabled, these archive
endpoints retain their existing public behavior and the key-management routes
are absent. `subscribeEvents`, `listSegments`, and `getZstdDictionary` stay
public. Enabling the flag before issuing a consumer key will make archive
replay return 401 until a key is created.

Use the private control credential to call these additional paths under
`/hypercerts/v1`:

| Method and path | Request / result |
| --- | --- |
| `GET /archive-keys` | Lists key IDs, names, owners, minute limits, creation times and optional revocation times. Never returns key secrets or hashes. |
| `POST /archive-keys` | `{"name":"consumer name","owner":"team or person","requestsPerMinute":60,"archiveMegabytesPerMinute":100}`. Returns `201` with `key` metadata and a `token` shown only in this response. |
| `DELETE /archive-keys/{id}` | Revokes the key immediately; repeated revocation returns `204`. Unknown IDs return `404`. |

Names and owners are required free-form strings of at most 120 bytes. Both
limits must be integers from 1 to 100,000. One archive MB is 1,000,000 bytes.
The limits use independent UTC minute windows per key and reset at the next
minute (and on process restart). A successful plan or segment/block body spends
one request. Readiness failures, invalid or missing resources, 304 responses,
and quota denials spend neither request nor byte budget. Successful segment and
block downloads reserve the declared response length and one request together
before body delivery; a Range response spends its selected byte count. A quota
denial returns 429 with `Retry-After` until the next UTC minute. Missing,
invalid, or revoked keys return 401 with `WWW-Authenticate`. An individual
segment or block larger than a key's minute byte limit cannot be downloaded
whole with that key; issue a larger limit or use Range requests where supported.

The creation token is an opaque bearer secret. Store it in the consumer's
secret manager and send it as `Authorization: Bearer <token>` for archive XRPC
calls. The database stores only its SHA-256 digest. Revocation is durable;
keys and their metadata survive restarts. Do not log or persist the one-time
creation response body. The control API and consumer archive calls must be
carried over private transport or TLS.

When Jetstream must clear a Relay source's `RecoveryRequired` flag, configure
both `JETSTREAM_RELAY_CONTROL_URL` and
`JETSTREAM_RELAY_CONTROL_TOKEN_FILE`. The URL is the private Relay control
origin; the token file is a mounted copy of Relay's private-control credential,
read once at startup and never accepted as a command-line value. Configure
neither setting for standalone Jetstream. Configuring only one is an error.
Keep the URL on private TLS or an explicitly trusted private network, mount the
token read-only only into Jetstream, and do not expose either setting through
the public listener, browser administration API, image, or repository. After a
job's current-state completion is durable, Jetstream submits the bounded receipt
to Relay. Transport failures remain pending and retry with a persisted bounded
backoff; a Relay 409 stale-revision conflict is terminal for that old receipt.

All paths below start with `/hypercerts/v1`:

| Method and path | Request / result |
| --- | --- |
| `GET /policy` | Current revision and exact collection list. |
| `PUT /policy` | `{"expectedRevision":1,"collections":["app.bsky.feed.post"]}`; atomically updates policy and jobs. Explicit `[]` disables record acquisition. |
| `GET /sources` | Explicit PDS origins and enabled flags. |
| `POST /sources` | `{"pds":"https://pds.example"}`; adds source and returns its job. |
| `DELETE /sources` | Same body; cancels acquisition without deleting the archive. |
| `POST /jobs` | `{"pds":"https://pds.example","reason":"backfill","requestId":"optional-idempotency-key"}` or reason `quota_recovery`; the same nonempty request ID returns its prior job, while unkeyed duplicate active work is reused and a later terminal recovery creates fresh work. |
| `GET /jobs?limit=100&after=<cursor>&pds=<origin>&state=<state>` | Page of jobs ordered by latest run: the newest of `lastProgressAt` and `lastFailure.failedAt`, falling back to `createdAt`, with ascending job ID breaking ties and jobs with no activity or creation time sorting last; maximum 200 jobs and optional `nextCursor` (the ID of the last returned job when the page is full). Optional exact `pds` filter; optional `state` filter of `pending`, `running`, `incomplete`, `failed`, `canceled`, `complete`, or `active` (pending or running). `state`, `pds` and `after` combine. An unknown `state` returns `400` `invalid_state`; an unknown `after` returns `400` `invalid_cursor`. A cursor resolves by current position, so progress or failure activity can move a job on a fresh listing; jobs created or moved before the cursor appear on a fresh listing. |
| `GET /snapshot-rejections?limit=100&after=<cursor>` | The most recent 1,000 bounded non-payload direct-PDS snapshot rejections, with optional repeated exact `pds` filters. Older rejections are evicted. Returns origin, policy/listed revisions, DID, kind/code and timestamp; never CAR bytes, records, tokens or storage keys. |
| `GET /coverage?limit=100&after=<pds>` | Schema v1 evidence for enabled sources at the current policy and exact source revision, sorted and paginated by PDS with optional repeated exact `pds` filters. `summary=1` preserves authoritative source, acquisition, history and live evidence; the aggregate always covers all enabled sources, not just this page. Unmatched jobs leave counts null, never zero. |
| `GET /jobs/{id}` | Durable state, progress, attempt count, coverage, and bounded execution diagnostics. |
| `GET /jobs/{id}/repositories?limit=100&after=<opaque-cursor>` | Snapshot-consistent frozen repository coordinates and sanitized retry state, including optional `failedAt` for recorded failures; maximum 200 rows per page. Unknown inventory returns `409`; expired snapshots return `410`; projections over 50,000 rows return `413`. |
| `POST /jobs/{id}/cancel` | Cancels pending/running work. |
| `POST /jobs/{id}/retry` | Resumes current-policy work from durable progress; a removed source or obsolete revision returns conflict. |

Each job reports `id`, `pds`, `policy.revision`, `policy.collections`, `reason`,
`state`, `attempts`, `completedRepos` (count), `totalRepos` with
`totalReposKnown`, page `cursor`, optional `lastProgressAt`, bounded `errorCode`,
optional `lastFailure`, creation/start/finish times, `coverage`,
`diagnostics`, and `acquisition` (the same object coverage reports; `null` counts
mean not recorded). Job states are
`pending`, `running`, `failed`, `canceled`, `incomplete`, and `complete`. A
completed job identifies the exact PDS origin and policy revision whose
**current state** it covers. An unreachable PDS returns `incomplete`, never
`complete`.

Errors use a bounded JSON `error` code: 400 invalid input, 401 authentication,
404 unknown job/source, 409 policy/state conflict, 410 expired repository snapshot,
413 oversized repository projection, and 500 persistence failure.
Mutation bodies are limited to 64 KiB and reject unknown fields/trailing JSON.
Local persistence errors do not acknowledge a successful change or expose raw
storage errors. Job progress and outcomes survive restart.

### Backfill command receipts

Job creation and retry/cancel commands have separate durable receipt namespaces.
Existing mixed receipts are migrated when the job store opens, preserving retries
from the administration journal across upgrades. Do not downgrade to a version
that predates separate action receipts while journal commands can still be retried.

Receipts currently have no expiry: an old journal retry must never repeat a later
side effect. Job history and receipts share the persisted job-state document, so
its size and rewrite cost grow with operator activity. Monitor metadata volume and
command latency. Receipt pruning requires an agreed journal retry cutoff and an
atomic migration to per-key storage; arbitrary age/count eviction is not safe.

## Disposable T15-core acceptance evidence

`../tests/acceptance/run T15-core` uses the acceptance-tag image plus
`JETSTREAM_ACCEPTANCE_PRIVATE_HOSTS=true`, the same two-part private-fixture gate
as T01. It mounts a generated control-token file into the private Docker-network
listener (`JETSTREAM_DEBUG_ADDR`); no control port is published to the host. The
in-network driver adds `https://pds-a.test` through `/hypercerts/v1/sources`, then
uses jobs/retry and `snapshot-rejections` to retain sanitized phase evidence.

Its default-pass-through Node fault proxy can target PLC DID resolution with a
5xx, PDS `listRepos` with a 5xx, or replace a selected DID document's signing key.
The run restarts Jetstream before identity and source retries, then after the
invalid-signature rejection. It asserts valid selected archive materialization,
transient incomplete/no-rejection outcomes followed by same-job completion, and
one restart-durable non-payload `verification_failed` rejection with no archive
row for the invalid record. Artifacts are evidence only when a command run exits
successfully; generated credentials are removed during cleanup.
