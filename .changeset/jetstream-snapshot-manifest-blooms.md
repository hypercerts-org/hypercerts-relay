---
'hypercerts-relay': patch
---

Jetstream snapshot reconciliation uses the resident archive manifest instead of reopening every sealed segment for each backfill snapshot or live resync.

- Reconciles skip sealed segments and blocks the manifest blooms rule out, while still walking active and unresident segments; reconciliation results are unchanged.
- Live resyncs no longer stall ingestion while every sealed segment's metadata is re-read.
