"""
AIOps Port Hardening Advisor

A lightweight advisory module that monitors the aiops:network stream for
listening-port events and publishes structured security findings to the
aiops:security_findings Redis Stream.

Detections:
  - Redis / Memcached / Elasticsearch exposed on 0.0.0.0
  - Database ports (MySQL, PostgreSQL, MongoDB, MSSQL, Oracle) accessible externally
  - Uncommon or unusual high-number listening ports  
  - Well-known attack surface services running on default ports

Design principles (matching project conventions):
  - Follows ServiceConfig + setup_logging pattern from existing services
  - Non-blocking Redis operations with bounded memory
  - Graceful shutdown via signal handler
  - Publishes to aiops:security_findings (new stream, additive)
  - No changes to any existing stream
"""

import json
import logging
import signal
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Set

import redis


# ============================================================================
# Configuration
# ============================================================================

class ServiceConfig:
    """Load configuration from JSON file."""

    def __init__(self, config_path: str = "security_advisor_config.json"):
        with open(config_path, "r") as f:
            self.config = json.load(f)

    def get(self, key: str, default=None):
        return self.config.get(key, default)

    @property
    def redis_host(self) -> str:
        return self.config.get("redis_host", "localhost")

    @property
    def redis_port(self) -> int:
        return self.config.get("redis_port", 6379)

    @property
    def redis_db(self) -> int:
        return self.config.get("redis_db", 0)

    @property
    def redis_password(self) -> str:
        return self.config.get("redis_password", "")

    @property
    def network_stream(self) -> str:
        return self.config.get("network_stream", "aiops:network")

    @property
    def findings_stream(self) -> str:
        return self.config.get("findings_stream", "aiops:security_findings")

    @property
    def consumer_group(self) -> str:
        return self.config.get("consumer_group", "security-advisor")

    @property
    def consumer_name(self) -> str:
        return self.config.get("consumer_name", "advisor-worker-01")

    @property
    def scan_interval_seconds(self) -> int:
        return self.config.get("scan_interval_seconds", 60)

    @property
    def log_level(self) -> str:
        return self.config.get("log_level", "INFO")


# ============================================================================
# Logging
# ============================================================================

def setup_logging(log_level: str = "INFO") -> logging.Logger:
    logging.basicConfig(
        level=getattr(logging, log_level.upper(), logging.INFO),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler("security_advisor.log", mode="a"),
        ],
    )
    return logging.getLogger("aiops.security_advisor")


# ============================================================================
# Detection Rules
# ============================================================================

# Ports that must NEVER be publicly exposed
CRITICAL_EXPOSED_PORTS: Dict[int, Dict[str, Any]] = {
    6379:  {"service": "Redis",         "severity": 9,
            "recommendation": "Bind Redis to 127.0.0.1 and enable AUTH (requirepass). "
                              "Exposed Redis allows unauthenticated command execution."},
    11211: {"service": "Memcached",     "severity": 8,
            "recommendation": "Bind Memcached to localhost. Exposed instances allow "
                              "data exfiltration and DDoS amplification."},
    9200:  {"service": "Elasticsearch", "severity": 9,
            "recommendation": "Enable X-Pack security. Bind to localhost or use a "
                              "reverse proxy with authentication."},
    9300:  {"service": "Elasticsearch-Transport", "severity": 8,
            "recommendation": "Do not expose Elasticsearch transport port publicly."},
    5601:  {"service": "Kibana",        "severity": 7,
            "recommendation": "Place Kibana behind an authenticated reverse proxy."},
}

# Database ports — high severity if bound to 0.0.0.0
DB_PORTS: Dict[int, str] = {
    1433: "MSSQL",
    1521: "Oracle",
    3306: "MySQL",
    5432: "PostgreSQL",
    27017: "MongoDB",
    27018: "MongoDB-Alt",
    5984: "CouchDB",
    7474: "Neo4j",
}

# Remote-access / lateral-movement risk ports
RISKY_REMOTE_PORTS: Dict[int, Dict[str, Any]] = {
    22:   {"service": "SSH",           "severity": 5,
           "recommendation": "Ensure key-based auth only. Disable root login and "
                             "consider using a non-standard port with fail2ban."},
    23:   {"service": "Telnet",        "severity": 9,
           "recommendation": "Disable Telnet immediately. Use SSH instead."},
    3389: {"service": "RDP",           "severity": 8,
           "recommendation": "Restrict RDP to VPN or use RD Gateway. "
                             "Enable NLA and account lockout policy."},
    5985: {"service": "WinRM-HTTP",    "severity": 7,
           "recommendation": "Restrict WinRM to management hosts. "
                             "Use HTTPS (5986) and require Kerberos."},
    5986: {"service": "WinRM-HTTPS",   "severity": 6,
           "recommendation": "Restrict WinRM-HTTPS to management hosts only."},
    445:  {"service": "SMB",           "severity": 8,
           "recommendation": "Block SMB (445/TCP) at the perimeter firewall. "
                             "Disable SMBv1 immediately."},
    139:  {"service": "NetBIOS",       "severity": 7,
           "recommendation": "Disable NetBIOS over TCP/IP if not required."},
}


def _is_public_bind(ip: str) -> bool:
    """Return True if the address binds on all interfaces (publicly reachable)."""
    return ip in ("0.0.0.0", "::", "")


# ============================================================================
# Advisor Core
# ============================================================================

class PortHardeningAdvisor:
    """
    Consumes aiops:network listening-port events and emits security findings.

    A finding is emitted at most once per (machine_id, port) per scan cycle
    to avoid flooding the findings stream. A deduplicate set is reset every
    `dedup_ttl_seconds`.
    """

    def __init__(self, config_path: str = "security_advisor_config.json"):
        self.config = ServiceConfig(config_path)
        self.logger = setup_logging(self.config.log_level)
        self.redis_client = self._connect_redis()
        self.running = False

        # Deduplication: set of (machine_id, port) tuples seen this cycle
        self._seen_findings: Set[tuple] = set()
        self._last_dedup_reset = time.time()
        self._dedup_ttl = self.config.get("dedup_ttl_seconds", 300)

        self.stats = {
            "network_messages_processed": 0,
            "findings_published": 0,
        }

    # ------------------------------------------------------------------
    # Redis management
    # ------------------------------------------------------------------

    def _connect_redis(self) -> redis.Redis:
        client = redis.Redis(
            host=self.config.redis_host,
            port=self.config.redis_port,
            db=self.config.redis_db,
            password=self.config.redis_password or None,
            decode_responses=False,
            socket_connect_timeout=5,
        )
        client.ping()
        self.logger.info(
            f"Connected to Redis at {self.config.redis_host}:{self.config.redis_port}"
        )
        return client

    def _ensure_consumer_group(self):
        try:
            self.redis_client.xgroup_create(
                self.config.network_stream,
                self.config.consumer_group,
                id="0",
                mkstream=True,
            )
            self.logger.info(
                f"Created consumer group '{self.config.consumer_group}' "
                f"for {self.config.network_stream}"
            )
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                self.logger.warning(f"Consumer group setup: {exc}")

    # ------------------------------------------------------------------
    # Main service loop
    # ------------------------------------------------------------------

    def start(self):
        self.running = True
        self.logger.info("=" * 60)
        self.logger.info("Port Hardening Advisor Started")
        self.logger.info("=" * 60)
        self._ensure_consumer_group()

        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        self._processing_loop()

    def stop(self):
        self.logger.info("Stopping Port Hardening Advisor...")
        self.running = False

    def _signal_handler(self, signum, frame):
        self.logger.info(f"Received signal {signum}, shutting down...")
        self.stop()
        sys.exit(0)

    def _processing_loop(self):
        last_stats = time.time()

        while self.running:
            try:
                self._process_network_stream()

                # Reset dedup set periodically
                if time.time() - self._last_dedup_reset >= self._dedup_ttl:
                    self._seen_findings.clear()
                    self._last_dedup_reset = time.time()

                # Log stats every 60 s
                if time.time() - last_stats >= 60:
                    self.logger.info(
                        f"Stats | processed={self.stats['network_messages_processed']} | "
                        f"findings={self.stats['findings_published']}"
                    )
                    last_stats = time.time()

                time.sleep(0.1)

            except Exception as exc:
                self.logger.error(f"Error in processing loop: {exc}", exc_info=True)
                time.sleep(2)

    # ------------------------------------------------------------------
    # Stream processing
    # ------------------------------------------------------------------

    def _process_network_stream(self):
        try:
            messages = self.redis_client.xreadgroup(
                self.config.consumer_group,
                self.config.consumer_name,
                {self.config.network_stream: ">"},
                count=20,
                block=200,
            )
            if not messages:
                return

            for stream_name, stream_messages in messages:
                for message_id, message_data in stream_messages:
                    try:
                        payload_json = message_data.get(b"payload", b"{}")
                        payload = json.loads(payload_json)
                        machine_id = payload.get("machine_id", "unknown")
                        events = payload.get("network_events", [])

                        for evt in events:
                            if isinstance(evt, dict) and evt.get("event_type") == "listening_port":
                                self._evaluate_listening_port(machine_id, evt)

                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                        self.stats["network_messages_processed"] += 1

                    except Exception as exc:
                        self.logger.error(f"Error processing message {message_id}: {exc}")
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)

        except Exception as exc:
            self.logger.error(f"Error reading network stream: {exc}")

    # ------------------------------------------------------------------
    # Analysis rules
    # ------------------------------------------------------------------

    def _evaluate_listening_port(self, machine_id: str, evt: Dict[str, Any]):
        """Apply all hardening rules to a single listening-port event."""
        port = evt.get("dest_port")
        bind_ip = evt.get("source_ip", "")
        process_name = evt.get("process_name", "unknown")

        if port is None:
            return

        dedup_key = (machine_id, port)
        if dedup_key in self._seen_findings:
            return

        finding: Optional[Dict[str, Any]] = None

        # --- Rule 1: Critical in-memory data store / search engine exposed ---
        if port in CRITICAL_EXPOSED_PORTS and _is_public_bind(bind_ip):
            meta = CRITICAL_EXPOSED_PORTS[port]
            finding = {
                "finding_type": f"exposed_{meta['service'].lower().replace('-', '_')}",
                "severity": meta["severity"],
                "recommendation": meta["recommendation"],
                "detail": f"{meta['service']} (port {port}) bound to {bind_ip or '0.0.0.0'}",
            }

        # --- Rule 2: Database port exposed publicly ---
        elif port in DB_PORTS and _is_public_bind(bind_ip):
            svc = DB_PORTS[port]
            finding = {
                "finding_type": "exposed_database_port",
                "severity": 8,
                "recommendation": (
                    f"Bind {svc} to 127.0.0.1 or restrict access via firewall rules. "
                    f"Exposed database ports are a primary ransomware vector."
                ),
                "detail": f"{svc} (port {port}) bound to {bind_ip or '0.0.0.0'} "
                          f"by process '{process_name}'",
            }

        # --- Rule 3: Risky remote-access port exposed ---
        elif port in RISKY_REMOTE_PORTS and _is_public_bind(bind_ip):
            meta = RISKY_REMOTE_PORTS[port]
            finding = {
                "finding_type": f"exposed_{meta['service'].lower().replace('-', '_')}",
                "severity": meta["severity"],
                "recommendation": meta["recommendation"],
                "detail": f"{meta['service']} (port {port}) is publicly accessible "
                          f"on {bind_ip or '0.0.0.0'}",
            }

        # --- Rule 4: High-number unusual port (>49151) — possible backdoor / RAT ---
        elif port > 49151 and _is_public_bind(bind_ip):
            finding = {
                "finding_type": "unusual_high_port_listening",
                "severity": 5,
                "recommendation": (
                    f"Investigate port {port} (process: {process_name}). "
                    f"High-numbered ports bound to 0.0.0.0 may indicate a backdoor "
                    f"or misconfigured service."
                ),
                "detail": f"Port {port} open on all interfaces by '{process_name}'",
            }

        if finding is None:
            return

        self._seen_findings.add(dedup_key)

        event = {
            "machine_id": machine_id,
            "timestamp": datetime.utcnow().isoformat(),
            "port": port,
            "bind_address": bind_ip or "0.0.0.0",
            "process_name": process_name,
            **finding,
        }

        self._publish_finding(event)

    # ------------------------------------------------------------------
    # Publishing
    # ------------------------------------------------------------------

    def _publish_finding(self, finding: Dict[str, Any]):
        try:
            payload = {"payload": json.dumps(finding)}
            stream_id = self.redis_client.xadd(
                self.config.findings_stream,
                payload,
                maxlen=5000,
                approximate=True,
            )
            self.stats["findings_published"] += 1
            self.logger.warning(
                f"[FINDING] {finding['finding_type']} | "
                f"machine={finding['machine_id']} | "
                f"severity={finding['severity']} | "
                f"port={finding['port']} | stream_id={stream_id}"
            )
        except Exception as exc:
            self.logger.error(f"Error publishing finding: {exc}")


# ============================================================================
# Main
# ============================================================================

def main():
    print("=" * 60)
    print("AIOps Port Hardening Advisor")
    print("=" * 60)

    try:
        advisor = PortHardeningAdvisor(config_path="security_advisor_config.json")
        advisor.start()
    except KeyboardInterrupt:
        print("\nShutdown requested")
    except Exception as exc:
        print(f"Fatal error: {exc}")
        logging.error(f"Fatal error: {exc}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
