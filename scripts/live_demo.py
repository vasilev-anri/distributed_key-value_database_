#!/usr/bin/env python3
"""Verified, real-socket presentation of independent C++ database processes.

Starts its own isolated nodes, checks every claimed result, and terminates only
the processes it started. No fixture, mock store, central server or cloud is used.
"""
import argparse
import datetime
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import struct
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
HEADER = struct.Struct("!HBBBBHQQI")
PUT, GET, DELETE, STATUS, LOCATE = range(1, 6)
STATUS_NAMES = ["OK", "NOT_FOUND", "INVALID_REQUEST", "KEY_TOO_LARGE", "VALUE_TOO_LARGE",
                "REPLICATION_FAILED", "UNAVAILABLE", "INTERNAL_ERROR"]


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def key_hash(text):
    """The deterministic FNV-1a + SplitMix finalizer in src/cluster/hash.h."""
    mask = (1 << 64) - 1
    value = 14695981039346656037
    for byte in text.encode("utf-8"):
        value = ((value ^ byte) * 1099511628211) & mask
    value = ((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9) & mask
    value = ((value ^ (value >> 27)) * 0x94d049bb133111eb) & mask
    return value ^ (value >> 31)


class Client:
    def __init__(self, host="::1", timeout=0.5):
        self.host = host
        self.timeout = timeout
        self.sender = secrets.randbits(64)

    def request(self, port, operation, key="", value="", attempts=3):
        payload = b""
        if operation != STATUS:
            k = key.encode("utf-8")
            require(len(k) <= 128, "key is too long")
            payload = struct.pack("!H", len(k)) + k
        if operation == PUT:
            v = value.encode("utf-8")
            require(len(v) <= 1024, "value is too long")
            payload += struct.pack("!I", len(v)) + v
        request_id = secrets.randbits(64)
        request = HEADER.pack(0x4B56, 1, operation, 0, 0, 0, request_id, self.sender, len(payload)) + payload
        family = socket.AF_INET6 if ":" in self.host else socket.AF_INET
        with socket.socket(family, socket.SOCK_DGRAM) as sock:
            sock.connect((self.host, port))
            for _ in range(attempts):
                sock.send(request)
                deadline = time.monotonic() + self.timeout
                while time.monotonic() < deadline:
                    sock.settimeout(max(0.001, deadline - time.monotonic()))
                    try:
                        data = sock.recv(1233)
                    except socket.timeout:
                        break
                    if not 28 <= len(data) <= 1232:
                        continue
                    magic, version, kind, flags, status, _, rid, sender, size = HEADER.unpack_from(data)
                    if (magic, version, kind, rid, sender) != (0x4B56, 1, operation | 0x80, request_id, self.sender):
                        continue
                    require(size == len(data) - 28 and status < len(STATUS_NAMES), "malformed response")
                    return status, data[28:]
        raise TimeoutError(f"No response from [{self.host}]:{port}")

    def ok(self, port, operation, key="", value=""):
        status, payload = self.request(port, operation, key, value)
        require(status == 0, f"port {port}, operation {operation}, key {key!r}: {STATUS_NAMES[status]}")
        return payload

    def get(self, port, key):
        payload = self.ok(port, GET, key)
        require(len(payload) >= 4, "truncated value")
        size = struct.unpack_from("!I", payload)[0]
        require(size == len(payload) - 4, "incorrect value length")
        return payload[4:].decode("utf-8")

    @staticmethod
    def nodes(payload, offset):
        require(len(payload) > offset, "missing node count")
        count = payload[offset]
        require(count <= 16, "too many nodes")
        offset += 1
        nodes = []
        for _ in range(count):
            require(offset + 9 <= len(payload), "truncated node")
            node_id, size = struct.unpack_from("!QB", payload, offset)
            offset += 9
            require(offset + size + 1 <= len(payload), "truncated node address")
            address = payload[offset:offset + size].decode("utf-8")
            offset += size
            state = payload[offset]
            offset += 1
            require(state <= 3, "unknown node state")
            nodes.append({"id": f"{node_id:016x}", "address": address, "state": state})
        require(offset == len(payload), "trailing node-list bytes")
        return nodes

    def snapshot(self, port):
        payload = self.ok(port, STATUS)
        require(len(payload) >= 14, "truncated STATUS")
        node_id, keys, replicas = struct.unpack_from("!QIB", payload)
        return {"node_id": f"{node_id:016x}", "local_keys": keys, "replication_factor": replicas,
                "nodes": self.nodes(payload, 13)}

    def locate(self, port, key):
        payload = self.ok(port, LOCATE, key)
        require(len(payload) >= 9, "truncated LOCATE")
        return {"hash": f"{struct.unpack_from('!Q', payload)[0]:016x}", "nodes": self.nodes(payload, 8)}


class Demo:
    def __init__(self, args):
        self.args = args
        self.build = args.build_dir.resolve()
        self.logs = args.output.resolve()
        self.logs.mkdir(parents=True, exist_ok=True)
        self.client = Client()
        self.processes = {}
        self.files = []
        self.checks = []
        self.started = time.monotonic()
        self.step_count = 0
        self.report = {"started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                       "mode": "real C++ nodes, real UDP/TCP sockets and OpenDHT", "checks": self.checks}

    def step(self, title, explanation=""):
        self.step_count += 1
        print(f"\n=== {self.step_count}. {title} ===", flush=True)
        if explanation:
            print(explanation, flush=True)
        if not self.args.no_pause:
            input("Press Enter to demonstrate this step... ")

    def passed(self, name, details=None):
        self.checks.append({"name": name, "passed": True, "details": details})
        print(f"PASS: {name}", flush=True)

    def port(self, index):
        return self.args.base_port + index

    def dht(self, index):
        return self.args.dht_port + index

    def start(self, index, bootstrap=None):
        log = (self.logs / f"node-{index + 1}.log").open("a")
        self.files.append(log)
        binary = self.build / "k_v_db"
        command = [str(binary), "--listen", f"[::1]:{self.port(index)}", "--dht", str(self.dht(index)),
                   "--cluster", self.cluster]
        if bootstrap is not None:
            command += ["--bootstrap", f"[::1]:{self.dht(bootstrap)}"]
        if Path("/usr/bin/stdbuf").exists():
            command = ["/usr/bin/stdbuf", "-oL", "-eL"] + command
        self.processes[index] = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        print(f"Node {index + 1}: [::1]:{self.port(index)}, PID {self.processes[index].pid}", flush=True)

    def wait(self, check, description, timeout=25):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                if check():
                    return
            except (OSError, AssertionError, ValueError) as error:
                last = str(error)
            dead = [(i + 1, p.returncode) for i, p in self.processes.items() if p.poll() is not None]
            if dead:
                raise RuntimeError(f"Nodes exited unexpectedly: {dead}. See {self.logs}")
            time.sleep(0.1)
        raise TimeoutError(f"Timed out waiting for {description}. Last error: {last}. See {self.logs}")

    def joined(self, count):
        for i in range(count):
            nodes = self.client.snapshot(self.port(i))["nodes"]
            if len(nodes) != count or any(n["state"] not in (0, 1) for n in nodes):
                return False
        return True

    def assert_values(self, expected, count):
        for i in range(count):
            for key, value in expected.items():
                require(self.client.get(self.port(i), key) == value, f"wrong value for {key} through node {i + 1}")

    def stop(self, index, crash=False):
        process = self.processes.pop(index)
        if crash:
            process.kill()
        else:
            process.terminate()
        process.wait(timeout=5)

    def run(self):
        require((self.build / "k_v_db").is_file(), f"Build k_v_db first; missing in {self.build}")
        require(1 <= self.args.base_port <= 65532 and 1 <= self.args.dht_port <= 65532, "invalid base port")
        require(not set(range(self.args.base_port, self.args.base_port + 4)) & set(range(self.args.dht_port, self.args.dht_port + 4)),
                "data and DHT port ranges overlap")
        # Never kill or reuse someone else's running node.
        for i in range(4):
            for kind, port in [(socket.SOCK_STREAM, self.port(i)), (socket.SOCK_DGRAM, self.port(i)), (socket.SOCK_DGRAM, self.dht(i))]:
                with socket.socket(socket.AF_INET6, kind) as probe:
                    probe.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
                    probe.bind(("::", port))
        self.cluster = "kvdb-live-" + secrets.token_hex(6)
        self.step("Independent nodes discover each other", "Each process has its own store. OpenDHT introduces peers; there is no central database server.")
        self.start(0)
        time.sleep(0.5)
        self.start(1, 0)
        self.start(2, 0)
        self.wait(lambda: self.joined(3), "three-way discovery and TCP handshakes")
        self.passed("Three nodes discovered each other", [self.client.snapshot(self.port(i)) for i in range(3)])
        print(f"Open the Kotlin interface at host ::1, port {self.port(0)}.", flush=True)

        self.step("PUT, GET, update, LOCATE and DELETE", "Inspect these demo records with GET/LOCATE in Kotlin. Use a different key for extra manual writes.")
        expected = {"student101": "John", "alice": "Alice", "bob": "Bob", "course123": "Adaptive"}
        # Prepare an existing record whose primary will become peer 4. That
        # makes the later join exercise real synchronization of pre-existing data.
        future_id = key_hash(f"[::1]:{self.port(3)}")
        all_ids = [int(self.client.snapshot(self.port(i))["node_id"], 16) for i in range(3)] + [future_id]
        growth_key = next((f"growth-{i}" for i in range(10000)
                           if min(all_ids, key=lambda node: node ^ key_hash(f"growth-{i}")) == future_id), None)
        require(growth_key is not None, "could not select a record for the new peer")
        require(int(self.client.locate(self.port(0), growth_key)["hash"], 16) == key_hash(growth_key),
                "demo hash does not match backend ownership")
        expected[growth_key] = "Stored before peer 4 joined"
        for key, value in expected.items():
            self.client.ok(self.port(0), PUT, key, value)
        self.assert_values(expected, 3)
        location = self.client.locate(self.port(0), "student101")
        require(len(location["nodes"]) == 2, "LOCATE must list two responsible nodes")
        snapshots = [self.client.snapshot(self.port(i)) for i in range(3)]
        require(sum(s["local_keys"] for s in snapshots) >= 2 * len(expected), "initial writes must have two stored copies")
        self.passed("Writes have two copies and reads work through all three nodes", location)
        self.client.ok(self.port(1), PUT, "student101", "John - updated")
        expected["student101"] = "John - updated"
        self.assert_values(expected, 3)
        self.client.ok(self.port(2), DELETE, "bob")
        expected.pop("bob")
        for i in range(3):
            require(self.client.request(self.port(i), GET, "bob")[0] == 1, "deleted key must be NOT_FOUND")
        self.passed("Updates and deletion are visible through every node")

        # Optional command for a real Kotlin client/UI check while these nodes are alive.
        if self.args.client_check:
            self.step("Kotlin interface against the real cluster")
            env = dict(os.environ, KVDB_LIVE_HOST="::1", KVDB_LIVE_PORTS=",".join(str(self.port(i)) for i in range(3)))
            subprocess.run(self.args.client_check, cwd=ROOT / "desktop-ui", env=env, check=True)
            self.passed("Kotlin client and Swing actions checked against the real three-node cluster")

        self.step("Crash the primary; read the surviving copy", "The primary is chosen from LOCATE, not hard-coded. Affected writes are expected to be refused.")
        primary_port = int(location["nodes"][0]["address"].rsplit(":", 1)[1])
        primary = primary_port - self.args.base_port
        replica_port = int(location["nodes"][1]["address"].rsplit(":", 1)[1])
        survivor = next(i for i in range(3) if i != primary and self.port(i) != replica_port)
        print(f"Crashing node {primary + 1} with SIGKILL. Continue through node {survivor + 1}.", flush=True)
        self.stop(primary, crash=True)
        self.wait(lambda: next(n["state"] for n in self.client.snapshot(self.port(survivor))["nodes"]
                               if n["address"].endswith(f":{primary_port}")) != 1, "primary failure detection", 8)
        require(self.client.get(self.port(survivor), "student101") == expected["student101"], "replica read failed")
        status, _ = self.client.request(self.port(survivor), PUT, "student101", "must-not-be-written")
        require(status == 6, f"expected UNAVAILABLE for a known-dead primary, got {STATUS_NAMES[status]}")
        self.passed("Reads survive primary failure; affected write returns UNAVAILABLE")
        if not self.args.no_pause:
            input("Inspect the failed node and read student101 in the Kotlin UI. Enter to restart it... ")

        self.step("Restart the empty node and recover its records")
        bootstrap = next(i for i in range(3) if i != primary)
        self.start(primary, bootstrap)
        self.wait(lambda: self.joined(3), "reconnected primary")
        self.wait(lambda: self.client.get(primary_port, "student101") == expected["student101"], "record recovery")
        self.assert_values(expected, 3)
        for i in range(3):
            require(self.client.request(self.port(i), GET, "bob")[0] == 1, "a deleted key was restored incorrectly")
        self.passed("Restarted primary recovered its data; deleted records remain deleted")

        self.step("Freeze a node without closing its sockets", "This checks heartbeat detection rather than relying only on a closed TCP connection.")
        frozen = 1
        observer = 0
        process = self.processes[frozen]
        os.kill(process.pid, signal.SIGSTOP)
        try:
            self.wait(lambda: next(n["state"] for n in self.client.snapshot(self.port(observer))["nodes"]
                                   if n["address"].endswith(f":{self.port(frozen)}")) != 1, "frozen-node heartbeat detection", 8)
            self.passed("Heartbeats detected a frozen node")
            if not self.args.no_pause:
                input("Observe the node state in Kotlin. Enter to resume this peer... ")
        finally:
            os.kill(process.pid, signal.SIGCONT)
        self.wait(lambda: self.joined(3), "reconnection after unfreeze")
        self.passed("Unfrozen node reconnected")

        self.step("A fourth peer joins the running system", "Existing peers discover it and synchronize the records it is now responsible for.")
        self.start(3, 0)
        self.wait(lambda: self.joined(4), "fourth peer discovery")
        self.wait(lambda: all(self.client.get(self.port(3), k) == v for k, v in expected.items()), "new-node reads")
        self.assert_values(expected, 4)
        new_id = self.client.snapshot(self.port(3))["node_id"]
        assigned = [k for k in expected if any(n["id"] == new_id for n in self.client.locate(self.port(0), k)["nodes"])]
        require(growth_key in assigned, "new peer was not assigned the pre-existing growth record")
        require(self.client.locate(self.port(3), growth_key)["nodes"][0]["id"] == new_id,
                "the growth record should now be owned by the new peer")
        require(self.client.get(self.port(3), growth_key) == expected[growth_key], "pre-existing data was not synchronized to the new primary")
        require(self.client.snapshot(self.port(3))["local_keys"] >= len(assigned), "new peer did not receive its assigned records")
        self.passed("Fourth peer joined and recovered pre-existing records it now owns", {"new_node_id": new_id, "assigned_keys": assigned})
        self.report["final_cluster"] = [self.client.snapshot(self.port(i)) for i in range(4)]
        if self.args.hold:
            print("\nVerified cluster remains running. Use Kotlin ports", ", ".join(str(self.port(i)) for i in range(4)), flush=True)
            input("Press Enter when your presentation is finished to stop these demo nodes... ")

    def close(self):
        for process in self.processes.values():
            if process.poll() is None:
                try:
                    os.kill(process.pid, signal.SIGCONT)
                    process.terminate()
                except ProcessLookupError:
                    pass
        for process in self.processes.values():
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for log in self.files:
            log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build")
    parser.add_argument("--output", type=Path, default=ROOT / "demo-runs" / datetime.datetime.now().strftime("%Y%m%d-%H%M%S"))
    parser.add_argument("--base-port", type=int, default=9001)
    parser.add_argument("--dht-port", type=int, default=4001)
    parser.add_argument("--no-pause", action="store_true", help="Run all assertions automatically")
    parser.add_argument("--hold", action="store_true", help="Leave the verified cluster running until Enter is pressed")
    parser.add_argument("--client-check", nargs=argparse.REMAINDER, help="Optional command to run with KVDB_LIVE_PORTS set")
    args = parser.parse_args()
    demo = Demo(args)
    result = 0
    try:
        demo.run()
        demo.report["passed"] = True
    except (Exception, KeyboardInterrupt) as error:
        demo.report["passed"] = False
        demo.report["error"] = str(error) or "Interrupted"
        print(f"\nFAIL: {demo.report['error']}", file=sys.stderr, flush=True)
        result = 1
    finally:
        demo.close()
        demo.report["duration_seconds"] = round(time.monotonic() - demo.started, 3)
        report = demo.logs / "verification.json"
        report.write_text(json.dumps(demo.report, indent=2) + "\n")
        print(f"\nEvidence: {report}", flush=True)
    return result


if __name__ == "__main__":
    sys.exit(main())
