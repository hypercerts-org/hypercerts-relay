---
'hypercerts-relay': patch
---

Jetstream snapshot and `#sync` reconciliation prepares archive scans off writer locks, the policy admission token, and the segment rewrite lock, then commits replacement rows. The final durable batch carries the final snapshot block's seq/next, attribution metadata, and per-collection snapshot boundary together; multi-block snapshots flush earlier blocks first and crash recovery relies on idempotent retry/rescan. A live `#sync`'s marker and verifier chain state become durable in a later batch, so a crash in between relies on Relay redelivery or a later resync (see `jetstream/README.md`).

- Slow scans no longer block live appends, `DrainDurability`, policy adoption, or compaction; active/unsealed segments are captured by frame-aligned byte range and scanned off-lock.
- Concurrent same-DID live rows newer than a prepared snapshot still win. Policy changes requeue the prepared work under the new policy revision; rewrite changes invalidate the rewrite epoch/prepared cut and retry a fresh cut.
- Direct-PDS job and failed-retry reconciliation plus `jobs.Manager.ApplyContext` no longer hold the global admission token or manager lock across preparation.
- Canceling a job, removing or re-revisioning its source, or changing policy waits for an in-flight snapshot commit to finish; once the request returns, that job writes nothing more.
