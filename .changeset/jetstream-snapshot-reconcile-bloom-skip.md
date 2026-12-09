---
'hypercerts-relay': patch
---

Jetstream spends much less time holding the archive writer while it reconciles a repository, during PDS backfill and live `#sync` handling, on archives with sealed segments.

- Reconciliation reads only the blocks of each sealed archive segment that can contain the repository's DID, instead of every block. Live events spend less time queued behind it. The unsealed active segment is still read in full.
- Reconciliation results are unchanged. No operator action or configuration change is required.
