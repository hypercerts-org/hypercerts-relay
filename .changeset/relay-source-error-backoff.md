---
'hypercerts-relay': patch
---

Relay now waits with growing backoff before redialing a source whose event processing fails without acknowledged cursor progress, instead of tight-loop retrying the same event. Identity lookup failures now log the affected DID and underlying cause. Failed events remain unacknowledged and retryable, so no operator action is required.
