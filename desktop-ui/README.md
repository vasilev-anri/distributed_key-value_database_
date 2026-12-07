# KV Console — Kotlin desktop interface

A desktop client for this repository's C++ distributed key-value database.
It talks directly to the existing version-1 binary UDP API. No backend changes,
HTTP adapter, web server or additional database are needed.

To integrate a downloaded copy, put the complete `desktop-ui` folder in the
root of your existing `distributed_key-value_database` repository. The C++
source and the existing build can stay as they are.

## Run the ready-built application

Install **Java 17 or newer**, then run:

```sh
java -jar build/libs/kv-console.jar
```

On Windows, double-click `run.bat`. On Linux or macOS, run `sh run.sh`.
The ready-built JAR includes the Kotlin runtime. The C++ backend runs separately
on Linux; the interface itself runs on Windows, Linux or macOS with a desktop.

The interface does not start or stop backend processes. Start the database
nodes first, then connect the interface to any reachable node.

## Build from source

Install a **JDK 17 or newer** (not only a JRE). Open this directory as a Gradle
project in IntelliJ IDEA, or use the included Gradle Wrapper. The first build
requires internet access. No separate Kotlin or Gradle installation is needed.

Windows PowerShell:

```powershell
.\gradlew.bat test fatJar
.\run.bat
```

Linux / macOS:

```sh
./gradlew test fatJar
./run.sh
```

Or use `./gradlew run` (`.\gradlew.bat run` on Windows).
Builds use Kotlin 2.2.21, Gradle 8.14.3 and Java-17-compatible bytecode.
The interface uses Swing from the JDK; there are no third-party UI libraries.

## Start your C++ cluster

Build the backend using the repository's main README. From the repository root,
start each command in a separate Linux terminal:

```sh
./build/k_v_db --listen '[::1]:9001' --dht 4001
./build/k_v_db --listen '[::1]:9002' --dht 4002 --bootstrap '[::1]:4001'
./build/k_v_db --listen '[::1]:9003' --dht 4003 --bootstrap '[::1]:4001'
```

In KV Console, enter host `::1`, UDP port `9001`, then **Connect**.
These addresses work when the backend and client share the same host network.
For Windows with a backend in WSL, a virtual machine or the cloud, enter an
address reachable from Windows instead. Try `127.0.0.1` if localhost forwarding
is configured; otherwise use the Linux host's reachable IP address. A firewall
must allow the client's UDP traffic. Cloud deployment still requires configuring
the backend's advertised addresses, TCP peer ports and DHT ports appropriately.

The timeout defaults to 700 ms per attempt, with three attempts. Increase it
for a slower network. The UI connects only to the entry node's UDP data port;
the backend manages the peer-to-peer TCP and OpenDHT connections.

## Features

| Control | What it does |
|---|---|
| Connect | Validates the endpoint with a real STATUS request |
| Save · PUT | Creates or overwrites a key with a UTF-8 text value |
| Read · GET | Reads a value; non-UTF-8 bytes are displayed as hexadecimal |
| Delete | Confirms before sending DELETE |
| Locate | Shows the key hash, primary and replica and highlights their nodes |
| Refresh | Refreshes the entry node's cluster snapshot |
| Live refresh | Polls STATUS every two seconds while idle |
| Request history | Lists manual requests, responses, latency and errors |
| Copy result | Copies the displayed result |
| Project guide | Explains the flow and backend limitations |

Keys are limited to **128 UTF-8 bytes** and values to **1,024 UTF-8 bytes**.
The counters measure bytes, not characters. Empty keys and values are accepted
because the C++ protocol supports them. Spaces in keys are preserved.

The cluster view is the **entry node's reported view**, not an independent
probe of every peer. The key count includes the copies stored on that one node,
not the total number of unique keys in the cluster. Links show the entry node's
reported peer connections. LOCATE shows assigned ownership, even for a key
that does not exist. It does not prove that either copy currently exists.

When the entry node becomes unreachable, green status indicators are removed
and the previous snapshot is explicitly marked offline. Connect to a surviving
node to continue. Switching nodes leaves the key/value input intact.

## Five-minute presentation flow

For a complete, verified live demonstration and commands for peers on team
computers, follow [the Step 2 guide](../LIVE_DEMO.md). The automatic demo uses
real independent C++ nodes with OpenDHT, UDP and TCP.

1. Start three backend nodes and connect to port 9001.
2. Enter key `student101`, value `John`, then click **Save · PUT**.
3. Click **Read · GET**, then **Locate**. Explain primary and replica.
4. Disconnect and connect through port 9002; read the same key.
5. Stop the key's primary in its Linux terminal. Keep the UI connected to a
   surviving entry node. Observe its state and read from the remaining replica.
6. Restart the stopped node to demonstrate recovery. Refresh or locate again.
7. Update the value, then delete it and show the NOT_FOUND result.

The backend restores copies when nodes reconnect or join. It does not replace
a permanently failed node automatically. Affected writes can fail while a
required copy is unavailable. A REPLICATION_FAILED response can occur after
the primary has already changed, so check the value before retrying. Memory
contents are lost if both copies are lost.

## Code map for team members

| File | Responsibility |
|---|---|
| `src/main/kotlin/kvdb/protocol/Protocol.kt` | Exact binary framing, payload validation and typed responses |
| `src/main/kotlin/kvdb/client/UdpClient.kt` | UDP requests, response matching, retry deadlines and cancellation |
| `src/main/kotlin/kvdb/ui/Main.kt` | Desktop layout, user flow, background work, refresh and topology |
| `src/test/kotlin/kvdb/ProtocolTest.kt` | Wire-format and malformed-response checks |
| `src/test/kotlin/kvdb/UdpClientTest.kt` | Real UDP tests for filtering, retry identity, timeout and cancellation |
| `src/test/kotlin/kvdb/CppInteropTest.kt` | C++ interoperability and actual Swing action checks |

The client retains the same sender ID and request ID for every retry of one
request, matching the backend's duplicate detection. Incoming replies must
match the destination, operation, sender ID and request ID. Malformed or
unrelated datagrams are ignored within a fixed timeout. Network work runs
away from the Swing event thread. Disconnect closes active sockets; session
IDs prevent old replies from updating a new connection.

## Verify against the real C++ codec and handlers

The regular tests use local UDP sockets and do not require OpenDHT. For an
additional interoperability check on Linux with GCC 14:

```sh
./tools/check-interop.sh
```

This compiles an **isolated test fixture** from this repository's actual
`codec.cpp`, `request_handler.cpp`, `status_service.cpp` and `membership.cpp`.
It verifies PUT, GET, DELETE, STATUS and LOCATE, UTF-8 text, empty values and
Swing button actions against those C++ handlers. The fixture binds to loopback
on an unused port, is stopped on exit, and does not affect existing nodes.
It does not verify OpenDHT, replication or a deployed multi-node cluster.

The optional test screenshot can be written by setting
`KVDB_TEST_SCREENSHOT` to an absolute PNG path before running the script.

## Troubleshooting

- **No node listening:** start the backend or check the selected port.
- **No reply:** check the host address, firewall, UDP access and backend logs.
- **Unknown host:** enter a valid hostname or IP without a URL scheme.
- **UNAVAILABLE:** the required primary is down. Try reading through a survivor.
- **REPLICATION_FAILED:** a replica did not confirm; inspect the value and node logs.
- **Java not found:** install Java 17 or newer and reopen the terminal.
- **Build cannot find Java compiler:** install a JDK and set `JAVA_HOME` to it.
- **No graphical display:** run the client on your desktop. The C++ nodes may
  run on a server without a desktop.
