---
'hypercerts-relay': patch
---

- Relay marks an offline PDS host active only after its saved cursor advances and its source is enabled and validated. `idle`, `throttled`, and `banned` statuses stay unchanged on cursor saves.
- Disabling or removing a PDS source stops its connection and leaves the host offline unless it is banned. Re-enabling keeps it offline until the saved cursor advances, and public host status never reports a disabled or removed source as active. Stale automatic status updates cannot clear a ban.
- Existing disabled or removed sources are reconciled at startup so non-banned hosts report offline; banned hosts stay banned. No configuration change is required.
