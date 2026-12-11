---
'hypercerts-relay': minor
---

- Jetstream saves finished accounts in small groups, so backfill runs faster.
- `/status` numbers can be about a second behind while a job runs.
- If Jetstream crashes, accounts from the last unsaved group are downloaded again, and each uses up one of its three tries.
- If saving fails, Jetstream shuts down, including live data, and needs a restart. A restart picks up from the last good save.
