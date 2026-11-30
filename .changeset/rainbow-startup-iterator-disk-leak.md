---
'hypercerts-relay': patch
---

Rainbow now frees disk space used by expired events instead of keeping startup event files until the next restart. If the newest stored event is unreadable, Rainbow now resumes from its cursor file, if present. No action is required.
