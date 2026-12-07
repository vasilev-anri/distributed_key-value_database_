#!/usr/bin/env python3
"""Check the actual peer nodes on team computers without stopping any process."""
import argparse
import datetime
import json
from pathlib import Path
import secrets
import sys
import time

from live_demo import Client, PUT, GET, DELETE, require


def endpoint(text):
    if text.startswith("["):
        host, sep, port = text[1:].rpartition("]:")
    else:
        host, sep, port = text.rpartition(":")
    if not sep or not host or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise argparse.ArgumentTypeError("Use IP:port or [IPv6]:port")
    return host, int(port)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peer", type=endpoint, required=True, action="append", help="Repeat for each team computer")
    parser.add_argument("--output", type=Path, default=Path("peer-verification.json"))
    args = parser.parse_args()
    if not 3 <= len(args.peer) <= 16:
        parser.error("Provide between three and sixteen peer endpoints")
    if len(set(args.peer)) != len(args.peer):
        parser.error("Peer endpoints must be distinct")
    clients = [(Client(host, timeout=1.0), port) for host, port in args.peer]
    report = {"started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(), "peers": args.peer, "checks": []}
    key = "team-check-" + secrets.token_hex(6)
    wrote = False

    def passed(name):
        report["checks"].append({"name": name, "passed": True})
        print("PASS:", name, flush=True)

    try:
        deadline = time.monotonic() + 30
        while True:
            snapshots = [client.snapshot(port) for client, port in clients]
            ids = {s["node_id"] for s in snapshots}
            require(len(ids) == len(clients), "The endpoints must reach distinct backend nodes")
            if all(ids <= {n["id"] for n in s["nodes"] if n["state"] in (0, 1)} for s in snapshots):
                break
            require(time.monotonic() < deadline, "Peers did not establish mutual membership; check bootstrap, LAN IPs and TCP/UDP access")
            time.sleep(0.25)
        passed("Every team peer reports every other peer as connected")
        client, port = clients[0]
        client.ok(port, PUT, key, "Hello from the team")
        wrote = True
        for c, p in clients:
            require(c.get(p, key) == "Hello from the team", "Cross-peer read failed")
        passed("A value written through one peer is readable through every peer")
        location = client.locate(port, key)
        require(len(location["nodes"]) == 2, "LOCATE must report a primary and a replica")
        passed("LOCATE reports two responsible peer nodes")
        clients[-1][0].ok(clients[-1][1], PUT, key, "Updated from another peer")
        for c, p in clients:
            require(c.get(p, key) == "Updated from another peer", "Cross-peer update failed")
        passed("An update through another peer is visible to all peers")
        client.ok(port, DELETE, key)
        wrote = False
        for c, p in clients:
            require(c.request(p, GET, key)[0] == 1, "Deleted key should be NOT_FOUND")
        passed("Deletion is visible through every peer")
        report.update(passed=True, snapshots=snapshots, location=location)
        result = 0
    except Exception as error:
        report.update(passed=False, error=str(error))
        print("FAIL:", error, file=sys.stderr)
        result = 1
    finally:
        if wrote:
            try:
                clients[0][0].ok(clients[0][1], DELETE, key)
            except Exception:
                report["cleanup_needed_for_key"] = key
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
        print("Evidence:", args.output.resolve())
    return result


if __name__ == "__main__":
    sys.exit(main())
