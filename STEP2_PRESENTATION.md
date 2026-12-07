# Step 2 presentation: 25 minutes plus questions

Start with a working build and a rehearsed live demonstration. Keep the code
and the Kotlin client open. Every member should explain their actual work and
be able to follow a request through the whole system.

## Suggested speaking allocation

Use this as a presentation allocation, adjusting it to your actual contributions.

| Time | Presenter | Show and explain |
|---|---|---|
| 0–2 min | Dilshan | Problem, peer-to-peer solution and architecture |
| 2–7 min | UI presenter | Kotlin connection, PUT/GET/update/DELETE and LOCATE |
| 7–11 min | Networking presenter | UDP framing, forwarding and TCP peer messages |
| 11–15 min | Reactor/failure presenter | Event loop, heartbeats and a failed or frozen node |
| 15–21 min | Replication/DHT presenter | Discovery, two responsible copies, recovery and a joining peer |
| 21–25 min | Team | Verification evidence, actual contributions, challenges and limits |
| 25–30 min | All members | Individual questions and a requested small change |

## A simple opening explanation

“Our project is a distributed key-value database. Each peer runs its own process
and keeps part of the data. Peers communicate directly. A client can send a
request to any peer. That peer calculates the responsible node and forwards the
request when needed. We keep a primary and a replica, so a surviving copy can
answer reads after a node fails.”

## Code to have ready

| Question | Code to open | Main point |
|---|---|---|
| Where does a client request enter? | `main.cpp`, `src/handlers/udp_handler.cpp` | Datagram reception and request dispatch |
| What does the packet contain? | `src/protocol/protocol.h`, `src/protocol/codec.cpp` | Version, operation, IDs, lengths and payload |
| Where is data stored? | `src/storage/kv_store.h` | In-memory records, versions and deletion markers |
| Which peer owns a key? | `src/cluster/hash.h`, `src/cluster/membership.cpp` | Deterministic hashing and XOR distance |
| How does a request reach its owner? | `src/node/router.cpp` | Local handling, forwarding and replica reads |
| When is a write acknowledged? | `src/node/replicator.cpp` | Primary change, replica message and acknowledgement |
| How are frozen peers detected? | `src/cluster/peer_session.cpp`, `src/cluster/peer_manager.cpp` | PING/PONG, timeout and reconnection |
| How does discovery join the engine? | `src/dht/dht_node.cpp`, `src/handlers/mailbox.cpp`, `main.cpp` | OpenDHT callbacks posted to the event loop |
| How does recovery work? | `src/node/replicator.cpp`, `src/storage/kv_store.h` | Sync on reconnection and newer-version checks |
| How does Kotlin call the backend? | `desktop-ui/src/main/kotlin/kvdb/client/UdpClient.kt` | Direct UDP, matching replies and retries |
| How does the screen stay responsive? | `desktop-ui/src/main/kotlin/kvdb/ui/Main.kt` | Worker thread for network requests and Swing UI updates |

## Explain an example request

1. The client sends `PUT student101 John` to an entry peer over UDP.
2. That peer calculates the responsible primary from its membership.
3. The primary stores the value with a version and sends the replica over TCP.
4. After the replica acknowledges, the response returns to the client.
5. GET can fall back to a surviving copy. Affected writes can fail during an outage.

OpenDHT discovers peers. Your own membership code chooses key owners. Keep
that distinction clear when explaining the architecture.

## Each member's explanation

“My responsibility was ____. I completed ____. This code handles ____.
One problem I faced was ____. I solved it by ____. I checked it by ____.”

Describe completed work, including documentation or tests, accurately. Do not
describe the proposed responsibility list as proof of who implemented a feature.

## Be ready for questions

- Why use UDP for client operations and TCP between peers?
- What happens when a datagram or acknowledgement is lost?
- Why must retries retain the original sender and request IDs?
- What happens if a key's primary is down? What happens if its replica is down?
- What does REPLICATION_FAILED mean for the primary's stored value?
- Why does DELETE leave a marker?
- Why does LOCATE not prove that a key exists?
- Does the displayed key count represent the whole database?
- What happens if both copies are lost?
- How does another computer join without a central database server?
- What did your own tests prove, and which network setup did you actually test?

For a small code change, practise changing a button label and rebuilding the
Kotlin JAR with `./gradlew fatJar`. For a behaviour change, explain and demonstrate
the configurable request timeout or retry count. Follow the instructor's actual request.
