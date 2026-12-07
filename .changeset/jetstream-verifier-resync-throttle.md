---
'hypercerts-relay': minor
---

Jetstream now limits verifier full-repo resyncs to one per DID per `--resync-interval` (`JETSTREAM_RESYNC_INTERVAL`, default `10m`), counts refused resyncs in `jetstream_verifier_resyncs_throttled_total`, and serves committed chain state from a bounded in-memory cache. Failed-repo retries now also repair repos missing up to 32 PDS-confirmed `RecordNotFound` blocks by dropping those records (`jetstream_ingest_dropped_events_total{source="backfill",reason="record_unserved"}`) and advancing chain state, while repos with more than 32 missing paths remain retryable without automatic repair.
