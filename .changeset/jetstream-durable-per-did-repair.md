---
'hypercerts-relay': minor
---

Durable note-first repair for collection-selection mode, replacing inline live
downloads.

- A failed verification or `#sync` books a durable repair note; live ingestion
  never waits on downloads, repair jobs, stage space, or inbox space. A gated
  account `deleted` event or three consecutive `repo_not_found` failures
  abandon the note (logged and counted in process-local
  `jetstream_repair_abandoned_total{reason}`). Temporary account/repo states
  and bad commit signatures stay on the 6h retry and are not abandoned;
  transient failures never abandon. `jetstream_repair_parked_needs{reason}`
  gauges notes with a recorded last error.
- Repair fetches run in a separate worker pool (`--resync-workers`, default 4,
  max 32) with `--resync-timeout` default `2m` (range `1s`..`10m`; selection-off
  keeps atmos's 32 workers and 5m timeout). Fetches download `getRepo` directly,
  validate the commit and signature against the identity directory, check revs
  only against the note, and never advance live chain state while downloading.
  Per-DID `--resync-interval` (default 10m) is enforced across note
  deletion/recreation with a durable last-attempt record and floors retry
  backoff unless `--unlimited-resyncs` is set.
- While a DID is gated, validated events go to an ordered durable inbox; drain
  batches simple commits, reuses one archive scan, applies account/identity
  rows atomically with their replay ratchets, and preserves newer archived
  state on roll-forward. Retry worker errors back off durably; account and
  identity inbox rows are applied before only commit/sync rows may be discarded
  on give-up. A `publish_failed` job keeps its stage blob for recovery until a
  newer job replaces it or it is pruned, which removes the blob.
- New operator limits, with zero using defaults:
  `--repair-max-active-jobs` `64`, `--repair-max-stage-bytes` `32 MiB` (larger
  selected replacements end `stage_oversize` and remain parked),
  `--repair-max-inbox-rows` `4096` (an event with no selected rows counts as
  one row), `--repair-max-inbox-bytes` `16 MiB`, and
  `--repair-chunk-rows` `128`.
- Rollback to v0.13.0 requires draining `jetstream_repair_needs` and the queue,
  gates, inbox, and stage gauges to zero. Oversize, temporary-account, bad
  signature, and transient notes may stay parked/retrying; raise the budget or
  fix the source before rollback, or record the DIDs from logs as unrepaired
  holes (v0.13.0 will not detect them). `jetstream_repair_abandoned_total`
  resets on restart; use Prometheus `increase()` or the abandoned-note logs.
