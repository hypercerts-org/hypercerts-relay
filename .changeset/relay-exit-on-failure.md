---
'hypercerts-relay': patch
---

The Relay now exits non-zero when it loses its single-process rate admission lease or its API server stops with an error. Before, it shut down and exited 0, so a restart-on-failure policy never restarted it. A lease renewal that hangs on the database now counts as a lost lease once nothing has renewed for 30 seconds; before, source reads stopped and the process stayed up. A renewal that succeeds in the database after the Relay has already dropped its local lease now also counts as a lost lease. The process is forced to exit non-zero if it is still running 30 seconds after either failure, including when startup is hung. SIGINT and SIGTERM still exit 0. Operator action: run the Relay under a supervisor that restarts it on a non-zero exit.
