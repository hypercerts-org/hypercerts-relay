---
'hypercerts-relay': minor
---

Jetstream now allows at most one full-repo resync per DID every 10 minutes, so a repo that keeps failing verification no longer re-downloads its whole archive on every commit. The interval is configurable with the new `--resync-interval` flag (`JETSTREAM_RESYNC_INTERVAL`, default `10m`, `0` uses the default). Resyncs the budget refuses are counted in the new `jetstream_verifier_resyncs_throttled_total` metric instead of logged one by one.

The failed-repo retry loop now converges on repos whose PDS serves a `getRepo` CAR omitting record blocks the repository's own index references: when the PDS's record API confirms a missing record does not exist (`com.atproto.repo.getRecord` → `RecordNotFound`, at most 32 records per attempt), the replacement drops it, the stale archived row is deleted, and the DID's chain state advances to the fetched commit so live commits verify again. Records the PDS still serves keep the ordinary retryable failure. Dropped records are counted under the new `jetstream_ingest_dropped_events_total{source="backfill",reason="record_unserved"}` series.

Committed chain state is served from a bounded in-memory cache, removing a per-commit point read from the live path. No operator action is required for any of these changes.
