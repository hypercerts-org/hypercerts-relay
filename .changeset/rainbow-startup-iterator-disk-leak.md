---
'hypercerts-relay': patch
---

Rainbow now reclaims disk space for expired events without needing another restart. Previously, the startup cursor lookup kept every event file present at startup on disk until the next restart, so disk use could grow to about twice the retention window (`--persist-hours`). No operator action is required.

If the newest stored event cannot be decoded, Rainbow now logs `pebble seq fail` and resumes from its cursor file, which can be up to 5000 sequence numbers behind.
