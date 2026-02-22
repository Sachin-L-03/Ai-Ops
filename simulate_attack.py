"""
AIOps Demo Attack Simulator
===========================
Injects synthetic attack telemetry directly into the aiops:network Redis stream
so the full detection pipeline (Feature Service → Anomaly Service → RCA) can be
exercised end-to-end in a demo environment without any real network traffic.

Usage
-----
  python simulate_attack.py --scenario port_scan
  python simulate_attack.py --scenario connection_burst
  python simulate_attack.py --scenario brute_force
  python simulate_attack.py --scenario sensitive_port
  python simulate_attack.py --scenario all
  python simulate_attack.py --list

Scenarios
---------
  port_scan         Sequential port enumeration from a single source IP
  connection_burst  High-rate connection attempts to one target port
  brute_force       Repeated failed connections (SSH / RDP simulation)
  sensitive_port    Access to Redis, MySQL, MongoDB, RDP etc.
  all               Run all scenarios with a short delay between each

Options
-------
  --machine-id TEXT   Machine ID to attribute events to  [default: demo-machine-01]
  --attacker-ip TEXT  Simulated attacker source IP       [default: 192.168.0.200]
  --redis-host TEXT   Redis host                         [default: localhost]
  --redis-port INT    Redis port                         [default: 6379]
  --stream TEXT       Target Redis stream                [default: aiops:network]
  --dry-run           Print events without publishing
"""

import argparse
import json
import random
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

import redis


# ---------------------------------------------------------------------------
# Sensitive ports reference (matches network_collector.py)
# ---------------------------------------------------------------------------

SENSITIVE_PORTS: Dict[int, str] = {
    22: "SSH", 23: "Telnet", 3306: "MySQL", 5432: "PostgreSQL",
    6379: "Redis", 27017: "MongoDB", 1433: "MSSQL", 3389: "RDP",
    5985: "WinRM-HTTP", 5986: "WinRM-HTTPS", 445: "SMB", 139: "NetBIOS",
    21: "FTP", 8080: "HTTP-Alt", 8443: "HTTPS-Alt", 9200: "Elasticsearch",
    5601: "Kibana", 9092: "Kafka", 2181: "Zookeeper", 27018: "MongoDB-Alt",
}


# ---------------------------------------------------------------------------
# Event builders
# ---------------------------------------------------------------------------

def _ts() -> str:
    return datetime.utcnow().isoformat()


def _make_connection_event(
    machine_id: str,
    attacker_ip: str,
    dest_port: int,
    status: str = "success",
    duration_ms: int = 150,
    pid: int = 0,
    process_name: str = "unknown",
) -> Dict[str, Any]:
    return {
        "machine_id": machine_id,
        "timestamp": _ts(),
        "source_ip": attacker_ip,
        "dest_ip": "127.0.0.1",
        "dest_port": dest_port,
        "protocol": "tcp",
        "status": status,
        "connection_duration_ms": duration_ms,
        "process_name": process_name,
        "pid": pid,
        "connection_state": "ESTABLISHED" if status == "success" else "CLOSE_WAIT",
        "is_sensitive_port": dest_port in SENSITIVE_PORTS,
        "service_hint": SENSITIVE_PORTS.get(dest_port, ""),
        "event_type": "connection_event",
    }


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def scenario_port_scan(machine_id: str, attacker_ip: str) -> List[Dict[str, Any]]:
    """
    Sequential port scan: ports 20–1024 probed in order.
    Triggers: unique_ports_contacted rule and sequential_port_score rule.
    """
    print(f"  [+] Port scan: probing ports 20-1024 from {attacker_ip}")
    events = []
    for port in range(20, 1025):
        # Mostly failed, very short duration (classic SYN scan behaviour)
        status = "failed" if random.random() < 0.92 else "success"
        events.append(_make_connection_event(
            machine_id=machine_id,
            attacker_ip=attacker_ip,
            dest_port=port,
            status=status,
            duration_ms=random.randint(1, 50),
        ))
    return events


def scenario_connection_burst(machine_id: str, attacker_ip: str) -> List[Dict[str, Any]]:
    """
    Connection burst to port 80: 200 rapid connections.
    Triggers: connection_attempt_rate rule.
    """
    port = 80
    print(f"  [+] Connection burst: 200 connections to port {port} from {attacker_ip}")
    events = []
    for _ in range(200):
        events.append(_make_connection_event(
            machine_id=machine_id,
            attacker_ip=attacker_ip,
            dest_port=port,
            status="success",
            duration_ms=random.randint(10, 200),
        ))
    return events


def scenario_brute_force(machine_id: str, attacker_ip: str) -> List[Dict[str, Any]]:
    """
    SSH brute-force: 150 failed connection attempts to port 22.
    Triggers: failed_connection_ratio and sensitive_port_access rules.
    """
    port = 22
    print(f"  [+] Brute force: 150 failed SSH attempts from {attacker_ip}")
    events = []
    for i in range(150):
        status = "failed" if i % 20 != 0 else "success"
        events.append(_make_connection_event(
            machine_id=machine_id,
            attacker_ip=attacker_ip,
            dest_port=port,
            status=status,
            duration_ms=random.randint(30, 400),
            process_name="sshd",
        ))
    return events


def scenario_sensitive_port(machine_id: str, attacker_ip: str) -> List[Dict[str, Any]]:
    """
    Access to multiple sensitive service ports: Redis, MongoDB, RDP.
    Triggers: sensitive_port_access_count rule.
    Advisor findings: exposed_redis, exposed_database_port, exposed_rdp.
    """
    targets = [6379, 27017, 3389, 1433, 5432, 9200]
    print(f"  [+] Sensitive port probe: {targets} from {attacker_ip}")
    events = []
    for port in targets:
        events.append(_make_connection_event(
            machine_id=machine_id,
            attacker_ip=attacker_ip,
            dest_port=port,
            status="success",
            duration_ms=random.randint(20, 300),
        ))
    # Also inject listening-port events to trigger the advisor
    for port in targets:
        events.append({
            "machine_id": machine_id,
            "timestamp": _ts(),
            "source_ip": "0.0.0.0",
            "dest_ip": "",
            "dest_port": port,
            "protocol": "tcp",
            "status": "listening",
            "connection_duration_ms": -1,
            "process_name": SENSITIVE_PORTS.get(port, "unknown"),
            "pid": 0,
            "is_sensitive_port": True,
            "service_hint": SENSITIVE_PORTS.get(port, ""),
            "event_type": "listening_port",
        })
    return events


SCENARIO_MAP = {
    "port_scan": scenario_port_scan,
    "connection_burst": scenario_connection_burst,
    "brute_force": scenario_brute_force,
    "sensitive_port": scenario_sensitive_port,
}


# ---------------------------------------------------------------------------
# Publisher
# ---------------------------------------------------------------------------

def publish_events(
    r: Optional[redis.Redis],
    stream: str,
    machine_id: str,
    events: List[Dict[str, Any]],
    dry_run: bool = False,
) -> int:
    """
    Wrap events in a network payload and publish to the Redis stream.
    Batches events in groups of 50 to match existing backend conventions.
    Returns number of batches published.
    """
    batch_size = 50
    batches_sent = 0

    for i in range(0, len(events), batch_size):
        batch = events[i: i + batch_size]
        payload = {
            "machine_id": machine_id,
            "client_timestamp": time.time(),
            "server_timestamp": time.time(),
            "network_events": batch,
            "event_count": len(batch),
            "ingested_at": _ts(),
            "source": "simulate_attack.py",
        }
        if dry_run:
            print(f"  [DRY-RUN] Would publish batch of {len(batch)} events to {stream}")
        elif r is not None:
            r.xadd(stream, {"payload": json.dumps(payload)}, maxlen=10000, approximate=True)
            batches_sent += 1

    return batches_sent


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="AIOps Demo Attack Simulator — inject synthetic attack events",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument(
        "--scenario",
        choices=list(SCENARIO_MAP.keys()) + ["all"],
        default="all",
        help="Attack scenario to simulate (default: all)",
    )
    p.add_argument("--list", action="store_true", help="List available scenarios and exit")
    p.add_argument("--machine-id", default="demo-machine-01", help="Machine ID to attribute events to")
    p.add_argument("--attacker-ip", default="192.168.0.200", help="Simulated attacker source IP")
    p.add_argument("--redis-host", default="localhost", help="Redis host")
    p.add_argument("--redis-port", type=int, default=6379, help="Redis port")
    p.add_argument("--stream", default="aiops:network", help="Target Redis stream")
    p.add_argument("--dry-run", action="store_true", help="Print events without publishing to Redis")
    return p


def main():
    parser = build_parser()
    args = parser.parse_args()

    if args.list:
        print("\nAvailable scenarios:")
        for name, fn in SCENARIO_MAP.items():
            print(f"  {name:20s} — {fn.__doc__.strip().splitlines()[0]}")
        print()
        sys.exit(0)

    print("=" * 60)
    print("AIOps Demo Attack Simulator")
    print("=" * 60)
    print(f"  Machine ID  : {args.machine_id}")
    print(f"  Attacker IP : {args.attacker_ip}")
    print(f"  Stream      : {args.stream}")
    print(f"  Dry run     : {args.dry_run}")
    print()

    # Connect to Redis
    r: Optional[redis.Redis] = None
    if not args.dry_run:
        try:
            r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=False)
            r.ping()
            print(f"[OK] Connected to Redis at {args.redis_host}:{args.redis_port}")
        except Exception as exc:
            print(f"[ERROR] Cannot connect to Redis: {exc}")
            sys.exit(1)

    # Determine which scenarios to run
    scenarios_to_run = list(SCENARIO_MAP.items()) if args.scenario == "all" else [
        (args.scenario, SCENARIO_MAP[args.scenario])
    ]

    total_events = 0
    total_batches = 0

    for name, fn in scenarios_to_run:
        print(f"\n[SCENARIO] {name}")
        events = fn(args.machine_id, args.attacker_ip)
        batches = publish_events(r, args.stream, args.machine_id, events, dry_run=args.dry_run)
        total_events += len(events)
        total_batches += batches

        if not args.dry_run:
            print(f"  Published {len(events)} events in {batches} batch(es)")

        # Brief pause between scenarios so the feature service window is distinct
        if args.scenario == "all" and name != list(SCENARIO_MAP.keys())[-1]:
            print("  Waiting 2 s before next scenario...")
            time.sleep(2)

    print(f"\n{'='*60}")
    print(f"Simulation complete.")
    print(f"  Total events : {total_events}")
    if not args.dry_run:
        print(f"  Total batches: {total_batches}")
        print(f"  Stream       : {args.stream}")
        print()
        print("Next step: watch the anomaly service logs for RULE-ALERT messages,")
        print("then check aiops:anomalies and aiops:rca streams for AI analysis.")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
