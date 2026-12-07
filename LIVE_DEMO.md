# Step 2: run and demonstrate the peer-to-peer database

Each peer runs its own C++ process and keeps its own in-memory store. Peers
communicate directly. OpenDHT introduces peers; it is not a central database
server. The Kotlin application is a client and can connect to any peer.

This guide provides two demonstrations:

| Demonstration | Purpose |
|---|---|
| Independent processes on one Linux computer | Repeatable live checks of discovery, replication, failures, recovery and joining |
| Peers on different team computers | Show direct communication across your actual local network |

The automatic demonstration is evidence of independent processes communicating
over real sockets. It does not, by itself, prove connectivity between physical
computers on your university network. Use the team-peer checker for that.

## 1. Build the C++ backend once

Requirements: Linux, GCC 14, CMake 3.25 or newer, OpenDHT development files and
Python 3. Ubuntu 24.04 provides [GCC 14](https://packages.ubuntu.com/noble/g++-14)
and [OpenDHT](https://packages.ubuntu.com/noble/libopendht-dev) in its universe repository.

On Ubuntu 24.04:

```sh
sudo apt-get update
sudo apt-get install -y g++-14 cmake pkg-config libopendht-dev python3
cmake -S . -B build-live -DCMAKE_CXX_COMPILER=g++-14 -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build-live --parallel 2
ctest --test-dir build-live --output-on-failure
```

Use a new `build-live` directory instead of reusing the repository's committed
`build` directory, which contains generated files from another computer.
If you already have a working build, pass that directory to the scripts.

The Kotlin client needs Java 17 or newer. The ready-built application is included
at `desktop-ui/build/libs/kv-console.jar`; its source and build instructions are
in [desktop-ui/README.md](desktop-ui/README.md).

## 2. Start the interactive presentation

From the project root on Linux:

```sh
python3 scripts/live_demo.py --build-dir build-live --hold
```

The script pauses at each stage. It starts three independent database nodes,
then a fourth later. It checks actual responses and reports a failure if any
required result is wrong. It manages only the processes it starts.

Open the Kotlin client in a second terminal:

```sh
java -jar desktop-ui/build/libs/kv-console.jar
```

Connect to host `::1`, UDP port `9001` when the script says the three nodes are
connected. On Windows, run `desktop-ui/run.bat` and enter the reachable Linux
computer's IP instead, with the same UDP port. The network must allow the
client to reach that Linux computer.

Use GET and LOCATE to inspect the script's records. Use a separate key such as
`presentation-key` for your own manual PUT, update and DELETE actions. Keep
the automatic records unchanged so that the later recovery checks remain valid.

| Stage | What the script proves | What to show in Kotlin |
|---|---|---|
| Discovery | Three peers discover each other and connect over TCP | Three reported nodes and their states |
| Database operations | Values can be written, read, updated and deleted through different peers | PUT/GET/DELETE on your own presentation key |
| Placement | The backend reports a primary and a replica | LOCATE and the highlighted responsible pair |
| Primary crash | SIGKILL removes the primary; a surviving copy still answers reads | Connect to the survivor printed by the script, then GET `student101` |
| Write refusal | A write requiring the dead primary returns UNAVAILABLE | Explain the expected availability limit |
| Recovery | The restarted node recovers records from another peer | Refresh and read the recovered value |
| Frozen peer | Heartbeats notice a peer whose sockets remain open | Watch its reported state change before resuming it |
| New peer | A fourth peer joins and receives a record stored before it joined | Four reported nodes and updated ownership |

The script prints which node it crashes. Read that line rather than assuming
the primary is always a particular node. While the primary is stopped, connect
the interface to the surviving entry node printed by the script.

At the end, `--hold` keeps the verified cluster running until you press Enter.
The script then shuts down its own nodes. To run all checks without pauses:

```sh
python3 scripts/live_demo.py --build-dir build-live --no-pause
```

Logs and a machine-readable `verification.json` are written under `demo-runs/`.
A successful exit and `"passed": true` mean the assertions completed; a printed
success message alone is not used as the test result.

If ports are already in use, choose different ranges:

```sh
python3 scripts/live_demo.py --build-dir build-live --base-port 9101 --dht-port 4101 --hold
```

Then connect the interface to UDP port `9101`.

## 3. Run a peer on each team computer

Use computers on a network that allows direct traffic between devices. Each
backend computer needs Linux and the built executable. A Windows computer can
run the Kotlin client and connect to a reachable Linux peer. A Linux VM must
have networking that makes its advertised IP reachable by the other peers.

The addresses below are examples. Replace them with your computers' actual LAN
addresses. All computers must use the same `--cluster` name.

Computer A (`192.168.1.10`):

```sh
python3 scripts/peer_node.py --build-dir build-live --ip 192.168.1.10
```

Computer B (`192.168.1.11`):

```sh
python3 scripts/peer_node.py --build-dir build-live --ip 192.168.1.11 --bootstrap 192.168.1.10:4001
```

Computer C (`192.168.1.12`):

```sh
python3 scripts/peer_node.py --build-dir build-live --ip 192.168.1.12 --bootstrap 192.168.1.10:4001
```

Each computer uses its own IP with TCP/UDP port 9001 and DHT UDP port 4001.
Those port numbers can be identical on different computers. Advertise the
computer's reachable LAN address, not `127.0.0.1`, `::1` or `0.0.0.0`.

Allow these incoming connections between the team computers:

| Port | Protocol | Purpose |
|---|---|---|
| 9001 | UDP | Client requests and forwarding |
| 9001 | TCP | Peer coordination, heartbeats, replication and recovery |
| 4001 | UDP | OpenDHT discovery |

Limit access to the trusted team network. The engine has no authentication.
Some university Wi-Fi networks isolate devices from one another; use a network
that permits peer traffic if discovery or requests are blocked.

In Kotlin, connect to any one of the three real LAN IPs and port 9001. Write a
key through A, disconnect, connect to B and read it. Then use C to update it.

A bootstrap peer is an introduction to the DHT, not a coordinator that owns all
records. A new peer may bootstrap through any running peer's DHT address.

## 4. Check communication between the team computers

From any computer running Python 3 that can reach the peers:

```sh
python3 scripts/check_peers.py \
  --peer 192.168.1.10:9001 \
  --peer 192.168.1.11:9001 \
  --peer 192.168.1.12:9001 \
  --output team-peer-verification.json
```

The checker verifies mutual membership, cross-computer reads, ownership, updates
and deletion. It uses its own randomly named record and deletes that record.
It does not stop any team peer. Save its report as evidence of your actual LAN run.

For the failure presentation, stop the primary shown by LOCATE on that computer,
read through a survivor, and restart the stopped computer's node with exactly
the same advertised IP and port. Recovery restores data from a surviving copy.

## 5. Optional automated Kotlin test against the live cluster

With JDK 17 or newer installed, the Linux demo can run the desktop integration
tests while its real nodes are running:

```sh
python3 scripts/live_demo.py --build-dir build-live --no-pause \
  --client-check ./gradlew test --tests kvdb.LiveClusterTest --rerun-tasks
```

The client command runs from `desktop-ui/`. The demo supplies
`KVDB_LIVE_HOST` and `KVDB_LIVE_PORTS`. These tests use real peers and the actual
Swing button actions. The separate interoperability fixture is not used for
these live-cluster tests.

## 6. Explain the limits accurately

- Values are in memory. Losing both copies loses the record.
- Reads can use a survivor. Affected writes can fail while a required peer is down.
- A failed replication acknowledgement does not guarantee the primary stayed unchanged.
- Recovery happens when a peer reconnects or joins. Permanently failed peers
  are not automatically removed and replaced.
- Rebalancing sends records to new owners. Old stored copies are not garbage-collected,
  so total local key counts may exceed two copies per record after membership changes.
- The UI shows the selected entry node's reported membership and local key count.
- The deployment is peer-to-peer on computers. The course's cloud evaluation
  item still needs agreement with the lecturer if cloud hosting is not part of your project.

See [STEP2_PRESENTATION.md](STEP2_PRESENTATION.md) for the presentation sequence
and the code sections to prepare.
