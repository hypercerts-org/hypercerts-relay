---
'hypercerts-relay': minor
---

Relay now records an upstream `OutdatedCursor` notice durably, logs it at error level, and arms one source recovery handoff so Jetstream current state can be reconciled without stalling live ingestion. Repeated notices while recovery is pending coalesce without an immediate revision bump or handoff storm, and require one fresh covering recovery after the pending receipt; only that follow-up receipt resolves the episode. Disabled, removed, banned, and unmanaged sources are not reactivated or armed for recovery, and the latest bounded continuity-loss evidence is shown on the private source view.
