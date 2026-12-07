#!/usr/bin/env python3
"""Start this computer's own database node, advertising a reachable LAN IP."""
import argparse
import ipaddress
import os
from pathlib import Path


def endpoint(ip, port):
    return f"[{ip}]:{port}" if ":" in ip else f"{ip}:{port}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ip", required=True, help="This computer's LAN IP, for example 192.168.1.10")
    parser.add_argument("--port", type=int, default=9001, help="UDP data and TCP peer port")
    parser.add_argument("--dht", type=int, default=4001, help="OpenDHT UDP port")
    parser.add_argument("--bootstrap", help="Any running peer's DHT endpoint, for example 192.168.1.10:4001")
    parser.add_argument("--cluster", default="kvdb-class-demo")
    parser.add_argument("--build-dir", type=Path, default=Path(__file__).resolve().parents[1] / "build")
    args = parser.parse_args()
    try:
        address = ipaddress.ip_address(args.ip)
    except ValueError:
        parser.error("--ip must be this computer's numeric IPv4 or IPv6 address")
    if address.is_unspecified or address.is_multicast:
        parser.error("Advertise a reachable address, not a wildcard or multicast address")
    if not all(1 <= p <= 65535 for p in (args.port, args.dht)):
        parser.error("Ports must be between 1 and 65535")
    if args.port == args.dht:
        parser.error("The DHT UDP port must differ from the data UDP port")
    binary = args.build_dir.resolve() / "k_v_db"
    if not binary.is_file() or not os.access(binary, os.X_OK):
        parser.error(f"Build the C++ backend first; executable not found: {binary}")
    command = [str(binary), "--listen", endpoint(str(address), args.port),
               "--dht", str(args.dht), "--cluster", args.cluster]
    if args.bootstrap:
        command += ["--bootstrap", args.bootstrap]
    print(f"This computer runs peer {endpoint(str(address), args.port)}", flush=True)
    print(f"Kotlin clients may connect to this IP and UDP port {args.port}.", flush=True)
    print("The bootstrap address is an introduction to another peer, not a central database server.", flush=True)
    os.execv(str(binary), command)


if __name__ == "__main__":
    main()
