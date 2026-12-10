---
'hypercerts-relay': minor
---

Jetstream backfill jobs now store each listed and completed repository as its own key instead of in job metadata, so the listing and completion set are no longer held in memory and `GET /status` computes coverage from counters, and an ordinary checkpoint writes a bounded number of keys. The last page of a retried failed job still scans and deletes completions in proportion to the PDS. `listRepos` is requested 1,000 at a time instead of 100. Keys of finished jobs are kept; there is no retention yet (roughly 110-140 MB per PDS of 650,000 repositories).

**Upgrade:** the first start converts existing job state in place, which cannot be undone. Back up the Jetstream data directory first and do not run an older Jetstream against it afterwards. Conversion took about 8 s per 1 million listed plus 1 million completed repositories on a laptop-class CPU with a local SSD (slower disks take longer), and about 1 GB of memory per 2 million entries. Leave free disk space on top of the old state for the converted state: at least the per-PDS size above (a test with 1 million listed plus 1 million completed repositories peaked 15 MB above its starting size). A start that runs out of space before the conversion commits fails and leaves the old state unchanged; if it fails just after, the converted state is already on disk, so restart with the new release. State Jetstream cannot validate is refused unchanged.

**Batched completions:** repository completions commit in batches of up to 256 or one second. Counters can trail a running job by about a second, more under lock contention. After a crash or power loss, repositories finished in that window are downloaded again, each with one of its three attempts spent, so repeated crashes can mark a repository unresolved. A crash while a repository's last attempt is being committed marks it unresolved without another download. Either way the job ends `incomplete` and an operator must retry it. A failed batch commit refuses all writes to job state until Jetstream restarts.

No configuration change is required; control API responses are unchanged.
