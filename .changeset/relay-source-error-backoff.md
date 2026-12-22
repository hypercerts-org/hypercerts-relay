---
'hypercerts-relay': minor
---

- Relay waits with growing, capped backoff before redialing after a source processing failure instead of tight-loop retrying the same event. A handler-failure wait resets only after the cursor advances past the failed position; a disconnect with no failed handler position resets when cursor progress is acknowledged.
- A source with no acknowledged cursor keeps the first observed sequence as its replay boundary and sends an explicit `cursor=0` when sequence 1 is the failed event, so the failed event is replayed instead of skipped. Failed events stay unacknowledged.
- Identity lookup failures log the affected DID, underlying cause, and classified kind (`not_found`, `transient`, or `no_endpoint`).
- Processing failures are counted per host with a bounded reason label in `relay_host_processing_failures_total`, and reconnect warnings log the retry attempt.
