"""
AIOps Network Security Collector

Lightweight psutil-based module for collecting network security telemetry.
Designed to slot into the existing AIOps agent threading model as a
new daemon thread without touching the agent's core collection loop.

Publishes structured events to aiops:network via the backend HTTP endpoint,
following the same pattern as metric/log payloads (HTTP → backend → Redis).

Collected telemetry:
  - Listening ports (with process attribution)
  - Active outbound / inbound connections (state changes only)
  - Per-process active connection counts
  - Connection duration estimation
  - Automatic sensitive-port tagging
"""

import logging
import socket
import time
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import psutil


# ---------------------------------------------------------------------------
# Ports considered sensitive for security monitoring
# ---------------------------------------------------------------------------

SENSITIVE_PORTS: Dict[int, str] = {
    21: "FTP",
    22: "SSH",
    23: "Telnet",
    25: "SMTP",
    53: "DNS",
    139: "NetBIOS",
    445: "SMB",
    1433: "MSSQL",
    1521: "Oracle",
    2181: "Zookeeper",
    3306: "MySQL",
    3389: "RDP",
    5432: "PostgreSQL",
    5601: "Kibana",
    5985: "WinRM-HTTP",
    5986: "WinRM-HTTPS",
    6379: "Redis",
    8080: "HTTP-Alt",
    8443: "HTTPS-Alt",
    9092: "Kafka",
    9200: "Elasticsearch",
    27017: "MongoDB",
    27018: "MongoDB-Alt",
}


# ---------------------------------------------------------------------------
# Collector
# ---------------------------------------------------------------------------

class NetworkSecurityCollector:
    """
    Collects network security telemetry via psutil.

    Designed to be instantiated once and called repeatedly by a daemon thread.
    State is tracked between calls to detect new connections / status changes
    without emitting an event for every already-known ESTABLISHED socket.
    """

    def __init__(self, machine_id: str):
        self.machine_id = machine_id
        self.logger = logging.getLogger("aiops.agent.network_security")
        self._local_ip: str = self._get_local_ip()

        # State tracking for connection events
        # key: (laddr_ip, laddr_port, raddr_ip, raddr_port)
        self._conn_first_seen: Dict[Tuple, float] = {}
        self._prev_connections: Dict[Tuple, str] = {}

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _get_local_ip(self) -> str:
        """Determine the primary local IP address."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            try:
                return socket.gethostbyname(socket.gethostname())
            except Exception:
                return "unknown"

    def _safe_process_name(self, pid: Optional[int]) -> str:
        """Return process name for a PID, or 'unknown' on any error."""
        if pid is None:
            return "unknown"
        try:
            return psutil.Process(pid).name()
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            return "unknown"

    def _ts(self) -> str:
        """ISO-8601 UTC timestamp."""
        return datetime.utcnow().isoformat()

    # ------------------------------------------------------------------
    # Public collection methods
    # ------------------------------------------------------------------

    def collect_listening_ports(self) -> List[Dict[str, Any]]:
        """
        Return one record per TCP port in LISTEN state.

        Includes process attribution and sensitive-port tagging.
        """
        results: List[Dict[str, Any]] = []
        try:
            for conn in psutil.net_connections(kind="inet"):
                if conn.status != "LISTEN":
                    continue
                port = conn.laddr.port if conn.laddr else None
                results.append({
                    "machine_id": self.machine_id,
                    "timestamp": self._ts(),
                    "source_ip": conn.laddr.ip if conn.laddr else "",
                    "dest_ip": "",
                    "dest_port": port,
                    "protocol": "tcp",
                    "status": "listening",
                    "connection_duration_ms": -1,
                    "process_name": self._safe_process_name(conn.pid),
                    "pid": conn.pid or 0,
                    "is_sensitive_port": bool(port and port in SENSITIVE_PORTS),
                    "service_hint": SENSITIVE_PORTS.get(port, "") if port else "",
                    "event_type": "listening_port",
                })
        except Exception as exc:
            self.logger.error(f"Error collecting listening ports: {exc}")
        return results

    def collect_connection_events(self) -> List[Dict[str, Any]]:
        """
        Return one record per *new or changed* TCP connection.

        Only emits events when a connection is first seen or changes state,
        keeping the per-cycle payload small without losing visibility.
        """
        events: List[Dict[str, Any]] = []
        now = time.time()
        current: Dict[Tuple, str] = {}

        try:
            for conn in psutil.net_connections(kind="inet"):
                if not conn.raddr:
                    continue  # listening / closed, handled elsewhere

                key: Tuple = (
                    conn.laddr.ip if conn.laddr else "",
                    conn.laddr.port if conn.laddr else 0,
                    conn.raddr.ip,
                    conn.raddr.port,
                )
                current[key] = conn.status

                is_new = key not in self._prev_connections
                state_changed = (
                    not is_new and self._prev_connections[key] != conn.status
                )

                if is_new:
                    self._conn_first_seen[key] = now

                if is_new or state_changed:
                    duration_ms = int(
                        (now - self._conn_first_seen.get(key, now)) * 1000
                    )
                    dest_port = key[3]
                    closed_states = {
                        "CLOSE_WAIT", "FIN_WAIT1", "FIN_WAIT2",
                        "TIME_WAIT", "CLOSED", "LAST_ACK",
                    }
                    status = (
                        "failed" if conn.status in closed_states else "success"
                    )

                    events.append({
                        "machine_id": self.machine_id,
                        "timestamp": self._ts(),
                        "source_ip": self._local_ip,
                        "dest_ip": key[2],
                        "dest_port": dest_port,
                        "protocol": "tcp",
                        "status": status,
                        "connection_duration_ms": duration_ms,
                        "process_name": self._safe_process_name(conn.pid),
                        "pid": conn.pid or 0,
                        "connection_state": conn.status,
                        "is_sensitive_port": dest_port in SENSITIVE_PORTS,
                        "service_hint": SENSITIVE_PORTS.get(dest_port, ""),
                        "event_type": "connection_event",
                    })

            # Clean up stale trackers for connections that no longer exist
            gone = set(self._prev_connections) - set(current)
            for k in gone:
                self._conn_first_seen.pop(k, None)
            self._prev_connections = current

        except Exception as exc:
            self.logger.error(f"Error collecting connection events: {exc}")

        return events

    def collect_per_process_network(self) -> Dict[str, Any]:
        """
        Return a lightweight per-process connection-count summary.

        Capped at 20 processes to keep payload small.
        Published as a single summary event.
        """
        proc_counts: Dict[int, int] = defaultdict(int)
        summary: List[Dict[str, Any]] = []

        try:
            for conn in psutil.net_connections(kind="inet"):
                if conn.pid and conn.status == "ESTABLISHED":
                    proc_counts[conn.pid] += 1

            for pid, count in sorted(
                proc_counts.items(), key=lambda x: x[1], reverse=True
            )[:20]:
                try:
                    name = psutil.Process(pid).name()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    name = "unknown"
                summary.append({
                    "pid": pid,
                    "process_name": name,
                    "active_connections": count,
                })

        except Exception as exc:
            self.logger.error(f"Error collecting per-process network: {exc}")

        return {
            "machine_id": self.machine_id,
            "timestamp": self._ts(),
            "event_type": "process_network_summary",
            "process_network": summary,
        }

    def collect_all(self) -> List[Dict[str, Any]]:
        """
        Convenience method: run all collectors and return combined list.

        The process-network summary is appended as a single item.
        """
        events: List[Dict[str, Any]] = []
        events.extend(self.collect_connection_events())
        events.extend(self.collect_listening_ports())
        events.append(self.collect_per_process_network())
        return events
