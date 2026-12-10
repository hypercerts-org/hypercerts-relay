---
'hypercerts-relay': minor
---

- Jetstream backfill jobs use much less memory and `/status` answers in about a millisecond, even for very large PDSes.
- Jetstream now asks each PDS for 1,000 accounts at a time instead of 100.
- **Before upgrading, back up the Jetstream data folder.** The first start converts the saved job progress to a new format, and older versions can't read it afterwards.
- The first start takes a few extra seconds and some extra memory and disk space (about 1 GB of memory per 2 million accounts).
- Finished jobs are not cleaned up yet, so each big PDS keeps using some disk space (about 110–140 MB per 650,000 accounts).
- No settings change.
