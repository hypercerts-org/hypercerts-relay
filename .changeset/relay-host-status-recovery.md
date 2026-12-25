---
'hypercerts-relay': patch
---

- Relay marks an offline PDS host active only after its saved cursor advances and its source is enabled and validated. `idle`, `throttled`, and `banned` statuses stay unchanged on cursor saves.
- Disabling or removing a PDS source stops its connection and leaves the host offline unless it is banned. Re-enabling does not itself activate the host: an offline host becomes active only when its saved cursor advances, and public host status never reports a disabled or removed source as active. An upstream `FutureCursor` rejection can still mark an enabled, validated host idle without cursor progress. Stale automatic status updates cannot clear a ban.
- Existing disabled or removed sources are reconciled at startup so non-banned hosts report offline; banned hosts stay banned. No configuration change is required. Do not roll back the binary after this migration; to recover, follow the restore procedure in [docs/upgrade-restore.md](https://github.com/hypercerts-org/hypercerts-relay/blob/main/docs/upgrade-restore.md), which restores a matching snapshot of all state owners and starts only a forward-compatible candidate.
