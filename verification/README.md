# Verification evidence

Validated on 21 November 2026 using independent C++ processes in one Linux
execution environment, with GCC 14.2 and OpenDHT 3.0 (Debian 3.0.1 package).
The backend was rebuilt from the supplied source.

| Check | Result |
|---|---|
| Rebuilt C++ unit tests | 124 passed |
| Kotlin protocol, UDP, C++ interoperability and live-cluster UI tests | 21 passed, none skipped |
| Live demonstration | All 9 checks passed |
| Final real cluster | 4 independent peer processes |
| Peer checker | 5 checks passed against local peer endpoints |
| Build without test dependencies | BUILD_TESTING=OFF configured successfully |

The live checks include actual discovery, two responsible copies, reads through
different entry peers, updates, deletion, a SIGKILL crash, surviving-replica
reads, expected write refusal, restart recovery, heartbeat detection of a
SIGSTOP-frozen peer, reconnection, and a joining peer receiving data stored
before it joined. The Kotlin tests drive the actual Swing interface against
three real backend processes and switch entry nodes.

The peer-checker run used loopback endpoints on this same Linux machine.
Its historical console labels mention computers, but this evidence is not a
physical multi-computer LAN test. Run scripts/check_peers.py on your own team
network to record that separate evidence. No cloud deployment was performed.

- live-demo.json: asserted live outcomes and cluster snapshots
- live-demo.log: execution transcript
- node-1.log through node-4.log: actual backend logs
- cpp-unit-tests.log: source-built backend test output
- kotlin-tests/: JUnit XML, including the two real-cluster tests
- peer-checker.json: peer checker outcomes and tested endpoints
- ../desktop-ui/docs/preview.png: the real interface connected to three peers
