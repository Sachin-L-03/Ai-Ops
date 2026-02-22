"""
AIOps Feature Engineering Service

A real-time feature engineering service that consumes raw telemetry from Redis Streams,
computes derived behavioral features, and publishes enriched feature vectors for ML models.

Features:
- Redis consumer groups for fault-tolerant stream processing
- In-memory rolling windows (5 minutes) per machine
- Rolling statistics (mean, std dev, rate of change)
- Network traffic rate calculation
- System pressure metrics
- Log-based counters (failed logins, errors)
- Continuous operation with graceful shutdown
"""

import json
import logging
import signal
import sys
import time
from collections import deque, defaultdict
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass, field, asdict

import numpy as np
import redis


# ============================================================================
# Configuration Management
# ============================================================================

class ServiceConfig:
    """Manages service configuration."""
    
    def __init__(self, config_path: str = "config.json"):
        """Load configuration from JSON file."""
        with open(config_path, 'r') as f:
            self.config = json.load(f)
    
    def get(self, key: str, default=None):
        """Get configuration value."""
        return self.config.get(key, default)
    
    @property
    def redis_host(self) -> str:
        return self.config['redis_host']
    
    @property
    def redis_port(self) -> int:
        return self.config['redis_port']
    
    @property
    def redis_db(self) -> int:
        return self.config.get('redis_db', 0)
    
    @property
    def redis_password(self) -> str:
        return self.config.get('redis_password', '')
    
    @property
    def metrics_stream(self) -> str:
        return self.config['metrics_stream']
    
    @property
    def logs_stream(self) -> str:
        return self.config['logs_stream']

    @property
    def network_stream(self) -> str:
        return self.config.get('network_stream', 'aiops:network')

    @property
    def features_stream(self) -> str:
        return self.config['features_stream']
    
    @property
    def consumer_group(self) -> str:
        return self.config['consumer_group']
    
    @property
    def consumer_name(self) -> str:
        return self.config['consumer_name']
    
    @property
    def window_size_seconds(self) -> int:
        return self.config.get('window_size_seconds', 300)
    
    @property
    def batch_size(self) -> int:
        return self.config.get('batch_size', 10)


# ============================================================================
# Logging Setup
# ============================================================================

def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """Configure structured logging."""
    logging.basicConfig(
        level=getattr(logging, log_level.upper(), logging.INFO),
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler('feature_service.log', mode='a')
        ]
    )
    return logging.getLogger('aiops.features')


# ============================================================================
# Data Models
# ============================================================================

@dataclass
class MetricsSnapshot:
    """Represents a single metrics snapshot."""
    timestamp: float
    cpu_percent: float
    memory_percent: float
    disk_percent: float
    network_bytes_sent: int
    network_bytes_recv: int
    
    @classmethod
    def from_payload(cls, payload: Dict[str, Any]) -> 'MetricsSnapshot':
        """Create snapshot from Redis payload."""
        metrics = payload.get('metrics', {})
        return cls(
            timestamp=payload.get('server_timestamp', time.time()),
            cpu_percent=metrics.get('cpu_percent', 0.0),
            memory_percent=metrics.get('memory_percent', 0.0),
            disk_percent=metrics.get('disk_percent', 0.0),
            network_bytes_sent=metrics.get('network_bytes_sent', 0),
            network_bytes_recv=metrics.get('network_bytes_recv', 0)
        )


@dataclass
class LogSnapshot:
    """Represents log data snapshot."""
    timestamp: float
    log_entries: List[Dict[str, Any]] = field(default_factory=list)
    
    @classmethod
    def from_payload(cls, payload: Dict[str, Any]) -> 'LogSnapshot':
        """Create snapshot from Redis payload."""
        return cls(
            timestamp=payload.get('server_timestamp', time.time()),
            log_entries=payload.get('logs', [])
        )


@dataclass
class FeatureVector:
    """Enriched feature vector for ML models."""
    machine_id: str
    timestamp: float
    
    # Raw metrics
    cpu_percent: float
    memory_percent: float
    disk_percent: float
    
    # Rolling statistics (5-min window)
    cpu_mean: float
    cpu_std: float
    memory_mean: float
    memory_std: float
    
    # Rate of change
    cpu_rate_of_change: float
    memory_rate_of_change: float
    
    # Network traffic rate (bytes/sec)
    network_send_rate: float
    network_recv_rate: float
    
    # Pressure metric
    system_pressure: float
    
    # Log-based counters (5-min window)
    failed_login_count: int
    error_log_count: int
    warning_log_count: int
    
    # Metadata
    window_size: int  # Number of samples in window

    # ---- Security features (rolling window, network stream) ----
    unique_ports_contacted: int = 0
    connection_attempt_rate: float = 0.0
    failed_connection_ratio: float = 0.0
    sequential_port_score: float = 0.0
    short_connection_ratio: float = 0.0
    sensitive_port_access_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for Redis."""
        return asdict(self)


# ============================================================================
# Network Security Rolling Window
# ============================================================================

@dataclass
class NetworkConnectionSample:
    """Single connection event from aiops:network."""
    timestamp: float
    dest_port: int
    status: str         # 'success' or 'failed'
    connection_duration_ms: int
    is_sensitive_port: bool
    src_ip: str


class NetworkSecurityWindow:
    """
    Rolling window of network connection events per machine.

    Computes security-focused features over a configurable time window
    using the same sliding-window pattern as RollingWindow.
    """

    def __init__(self, window_size_seconds: int = 300):
        self.window_size_seconds = window_size_seconds
        self.samples: deque = deque()

    def add_events(self, events: List[Dict[str, Any]]):
        """Ingest a batch of network events and prune stale data."""
        for evt in events:
            event_type = evt.get('event_type', '')
            if event_type not in ('connection_event', ''):
                continue          # skip listening_port / summary events
            try:
                sample = NetworkConnectionSample(
                    timestamp=time.time(),
                    dest_port=int(evt.get('dest_port') or 0),
                    status=evt.get('status', 'success'),
                    connection_duration_ms=int(evt.get('connection_duration_ms') or 0),
                    is_sensitive_port=bool(evt.get('is_sensitive_port', False)),
                    src_ip=str(evt.get('source_ip', '')),
                )
                self.samples.append(sample)
            except Exception:
                pass
        self._prune()

    def _prune(self):
        """Remove samples older than the window."""
        cutoff = time.time() - self.window_size_seconds
        while self.samples and self.samples[0].timestamp < cutoff:
            self.samples.popleft()

    def compute_security_features(self) -> Dict[str, Any]:
        """
        Compute the 6 security feature signals over the current window.

        Returns a dict with zero-safe defaults when the window is empty.
        """
        if not self.samples:
            return {
                'unique_ports_contacted': 0,
                'connection_attempt_rate': 0.0,
                'failed_connection_ratio': 0.0,
                'sequential_port_score': 0.0,
                'short_connection_ratio': 0.0,
                'sensitive_port_access_count': 0,
            }

        samples = list(self.samples)
        n = len(samples)
        window_secs = max(
            self.window_size_seconds,
            samples[-1].timestamp - samples[0].timestamp + 1,
        )

        ports = [s.dest_port for s in samples if s.dest_port > 0]
        unique_ports = len(set(ports))

        # Connection attempt rate (connections per second)
        attempt_rate = n / window_secs

        # Failed connection ratio
        failed = sum(1 for s in samples if s.status == 'failed')
        failed_ratio = failed / n if n else 0.0

        # Sequential port score: ratio of consecutive integer ports in set
        # High score (close to 1) indicates port scanning
        sorted_ports = sorted(set(ports))
        sequential_pairs = sum(
            1 for i in range(1, len(sorted_ports))
            if sorted_ports[i] - sorted_ports[i - 1] == 1
        )
        seq_score = sequential_pairs / max(1, len(sorted_ports) - 1) if len(sorted_ports) > 1 else 0.0

        # Short connection ratio: connections closed in < 200 ms
        short = sum(
            1 for s in samples
            if 0 <= s.connection_duration_ms < 200 and s.status == 'failed'
        )
        short_ratio = short / n if n else 0.0

        # Sensitive port access count
        sensitive_count = sum(1 for s in samples if s.is_sensitive_port)

        return {
            'unique_ports_contacted': unique_ports,
            'connection_attempt_rate': round(attempt_rate, 4),
            'failed_connection_ratio': round(failed_ratio, 4),
            'sequential_port_score': round(seq_score, 4),
            'short_connection_ratio': round(short_ratio, 4),
            'sensitive_port_access_count': sensitive_count,
        }


# ============================================================================
# Rolling Window Manager
# ============================================================================

class RollingWindow:
    """Manages rolling window of metrics for a single machine."""
    
    def __init__(self, window_size_seconds: int = 300, logger: Optional[logging.Logger] = None):
        """
        Initialize rolling window.
        
        Args:
            window_size_seconds: Size of the window in seconds (default: 300 = 5 minutes)
            logger: Logger instance
        """
        self.window_size_seconds = window_size_seconds
        self.logger = logger or logging.getLogger('aiops.features.window')
        
        # Deque for efficient append/pop operations
        self.metrics_window: deque = deque()
        self.logs_window: deque = deque()
        
        # Cache for last values (for rate of change)
        self.last_metrics: Optional[MetricsSnapshot] = None
    
    def add_metrics(self, snapshot: MetricsSnapshot):
        """Add metrics snapshot to window."""
        self.metrics_window.append(snapshot)
        self._cleanup_old_data()
        self.last_metrics = snapshot
    
    def add_logs(self, snapshot: LogSnapshot):
        """Add log snapshot to window."""
        self.logs_window.append(snapshot)
        self._cleanup_old_data()
    
    def _cleanup_old_data(self):
        """Remove data older than window size."""
        current_time = time.time()
        cutoff_time = current_time - self.window_size_seconds
        
        # Clean metrics window
        while self.metrics_window and self.metrics_window[0].timestamp < cutoff_time:
            self.metrics_window.popleft()
        
        # Clean logs window
        while self.logs_window and self.logs_window[0].timestamp < cutoff_time:
            self.logs_window.popleft()
    
    def compute_rolling_stats(self) -> Dict[str, float]:
        """
        Compute rolling statistics for CPU and memory.
        
        Returns:
            Dictionary with mean and std dev values
        """
        if not self.metrics_window:
            return {
                'cpu_mean': 0.0, 'cpu_std': 0.0,
                'memory_mean': 0.0, 'memory_std': 0.0
            }
        
        cpu_values = [m.cpu_percent for m in self.metrics_window]
        memory_values = [m.memory_percent for m in self.metrics_window]
        
        return {
            'cpu_mean': float(np.mean(cpu_values)),
            'cpu_std': float(np.std(cpu_values)),
            'memory_mean': float(np.mean(memory_values)),
            'memory_std': float(np.std(memory_values))
        }
    
    def compute_rate_of_change(self, current: MetricsSnapshot) -> Dict[str, float]:
        """
        Compute rate of change since last sample.
        
        Args:
            current: Current metrics snapshot
        
        Returns:
            Dictionary with rate of change values
        """
        if not self.last_metrics or len(self.metrics_window) < 2:
            return {'cpu_rate_of_change': 0.0, 'memory_rate_of_change': 0.0}
        
        # Get previous sample
        prev = self.metrics_window[-2] if len(self.metrics_window) >= 2 else self.last_metrics
        
        time_delta = current.timestamp - prev.timestamp
        if time_delta == 0:
            return {'cpu_rate_of_change': 0.0, 'memory_rate_of_change': 0.0}
        
        cpu_rate = (current.cpu_percent - prev.cpu_percent) / time_delta
        memory_rate = (current.memory_percent - prev.memory_percent) / time_delta
        
        return {
            'cpu_rate_of_change': float(cpu_rate),
            'memory_rate_of_change': float(memory_rate)
        }
    
    def compute_network_rate(self, current: MetricsSnapshot) -> Dict[str, float]:
        """
        Compute network traffic rate (bytes/sec).
        
        Args:
            current: Current metrics snapshot
        
        Returns:
            Dictionary with network send and receive rates
        """
        if not self.last_metrics or len(self.metrics_window) < 2:
            return {'network_send_rate': 0.0, 'network_recv_rate': 0.0}
        
        prev = self.metrics_window[-2] if len(self.metrics_window) >= 2 else self.last_metrics
        
        time_delta = current.timestamp - prev.timestamp
        if time_delta == 0:
            return {'network_send_rate': 0.0, 'network_recv_rate': 0.0}
        
        # Calculate bytes per second
        send_rate = (current.network_bytes_sent - prev.network_bytes_sent) / time_delta
        recv_rate = (current.network_bytes_recv - prev.network_bytes_recv) / time_delta
        
        # Ensure non-negative (handle counter resets)
        send_rate = max(0.0, send_rate)
        recv_rate = max(0.0, recv_rate)
        
        return {
            'network_send_rate': float(send_rate),
            'network_recv_rate': float(recv_rate)
        }
    
    def compute_log_counters(self) -> Dict[str, int]:
        """
        Compute counters from log entries within window.
        
        Returns:
            Dictionary with log-based counters
        """
        failed_login_count = 0
        error_log_count = 0
        warning_log_count = 0
        
        for log_snapshot in self.logs_window:
            for log_entry in log_snapshot.log_entries:
                level = log_entry.get('level', '').upper()
                message = log_entry.get('message', '').lower()
                
                # Count failed logins
                if 'failed login' in message or 'authentication fail' in message:
                    failed_login_count += 1
                
                # Count by log level
                if level == 'ERROR':
                    error_log_count += 1
                elif level == 'WARNING':
                    warning_log_count += 1
        
        return {
            'failed_login_count': failed_login_count,
            'error_log_count': error_log_count,
            'warning_log_count': warning_log_count
        }
    
    def get_window_size(self) -> int:
        """Get number of metrics samples in window."""
        return len(self.metrics_window)


# ============================================================================
# Feature Engineering Service
# ============================================================================

class FeatureEngineeringService:
    """Main feature engineering service."""
    
    def __init__(self, config_path: str = "config.json"):
        """Initialize the feature engineering service."""
        # Load configuration
        self.config = ServiceConfig(config_path)
        
        # Setup logging
        self.logger = setup_logging(self.config.get('log_level', 'INFO'))
        self.logger.info(f"Initializing Feature Engineering Service")
        
        # Connect to Redis
        self.redis_client = self._connect_redis()
        
        # Rolling windows per machine
        self.windows: Dict[str, RollingWindow] = {}

        # Network security windows per machine
        self.net_windows: Dict[str, NetworkSecurityWindow] = {}

        # Control flag
        self.running = False
        
        # Statistics
        self.stats = {
            'metrics_processed': 0,
            'logs_processed': 0,
            'features_published': 0,
            'machines_tracked': 0
        }
    
    def _connect_redis(self) -> redis.Redis:
        """Connect to Redis."""
        try:
            client = redis.Redis(
                host=self.config.redis_host,
                port=self.config.redis_port,
                db=self.config.redis_db,
                password=self.config.redis_password if self.config.redis_password else None,
                decode_responses=False,
                socket_connect_timeout=5
            )
            client.ping()
            self.logger.info(f"✓ Connected to Redis at {self.config.redis_host}:{self.config.redis_port}")
            return client
        except redis.ConnectionError as e:
            self.logger.error(f"✗ Failed to connect to Redis: {e}")
            raise
    
    def _ensure_consumer_groups(self):
        """Ensure consumer groups exist for streams."""
        streams = [self.config.metrics_stream, self.config.logs_stream, self.config.network_stream]

        for stream in streams:
            try:
                # Try to create consumer group
                self.redis_client.xgroup_create(
                    stream,
                    self.config.consumer_group,
                    id='0',
                    mkstream=True
                )
                self.logger.info(f"Created consumer group '{self.config.consumer_group}' for {stream}")
            except redis.ResponseError as e:
                if 'BUSYGROUP' in str(e):
                    self.logger.info(f"Consumer group already exists for {stream}")
                else:
                    self.logger.warning(f"Error creating consumer group for {stream}: {e}")
    
    def start(self):
        """Start the feature engineering service."""
        self.running = True
        self.logger.info("="*60)
        self.logger.info("Feature Engineering Service Started")
        self.logger.info("="*60)
        
        # Ensure consumer groups exist
        self._ensure_consumer_groups()
        
        self.logger.info(f"Consuming from:")
        self.logger.info(f"  - {self.config.metrics_stream}")
        self.logger.info(f"  - {self.config.logs_stream}")
        self.logger.info(f"Publishing to: {self.config.features_stream}")
        self.logger.info(f"Window size: {self.config.window_size_seconds}s")
        self.logger.info("="*60)
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        # Start processing loop
        self._processing_loop()
    
    def stop(self):
        """Stop the service gracefully."""
        self.logger.info("Stopping Feature Engineering Service...")
        self.running = False
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, initiating shutdown...")
        self.stop()
        sys.exit(0)
    
    def _processing_loop(self):
        """Main processing loop."""
        last_stats_time = time.time()
        
        while self.running:
            try:
                # Read from metrics stream
                metrics_processed = self._process_metrics_stream()

                # Read from logs stream
                logs_processed = self._process_logs_stream()

                # Read from network security stream
                self._process_network_stream()

                # Log statistics every 60 seconds
                current_time = time.time()
                if current_time - last_stats_time >= 60:
                    self._log_statistics()
                    last_stats_time = current_time
                
                # Small sleep if no data processed
                if metrics_processed == 0 and logs_processed == 0:
                    time.sleep(0.1)
                    
            except Exception as e:
                self.logger.error(f"Error in processing loop: {e}", exc_info=True)
                time.sleep(1)
    
    def _process_metrics_stream(self) -> int:
        """
        Process metrics from Redis stream.
        
        Returns:
            Number of messages processed
        """
        try:
            # Read from stream using consumer group
            messages = self.redis_client.xreadgroup(
                self.config.consumer_group,
                self.config.consumer_name,
                {self.config.metrics_stream: '>'},
                count=self.config.batch_size,
                block=100  # Block for 100ms
            )
            
            if not messages:
                return 0
            
            processed_count = 0
            
            for stream_name, stream_messages in messages:
                for message_id, message_data in stream_messages:
                    try:
                        # Parse payload
                        payload_json = message_data.get(b'payload', b'{}')
                        payload = json.loads(payload_json)
                        
                        machine_id = payload.get('machine_id')
                        if not machine_id:
                            self.logger.warning(f"Message missing machine_id: {message_id}")
                            self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                            continue
                        
                        # Create metrics snapshot
                        snapshot = MetricsSnapshot.from_payload(payload)
                        
                        # Get or create rolling window for machine
                        if machine_id not in self.windows:
                            self.windows[machine_id] = RollingWindow(
                                self.config.window_size_seconds,
                                self.logger
                            )
                            self.stats['machines_tracked'] = len(self.windows)
                        
                        window = self.windows[machine_id]
                        window.add_metrics(snapshot)
                        
                        # Compute features
                        features = self._compute_features(machine_id, snapshot, window)
                        
                        # Publish features
                        if features:
                            self._publish_features(features)
                            self.stats['features_published'] += 1
                        
                        # Acknowledge message
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                        
                        processed_count += 1
                        self.stats['metrics_processed'] += 1
                        
                    except Exception as e:
                        self.logger.error(f"Error processing metrics message {message_id}: {e}")
                        # Still acknowledge to prevent reprocessing
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
            
            return processed_count
            
        except Exception as e:
            self.logger.error(f"Error reading metrics stream: {e}")
            return 0
    
    def _process_logs_stream(self) -> int:
        """
        Process logs from Redis stream.
        
        Returns:
            Number of messages processed
        """
        try:
            messages = self.redis_client.xreadgroup(
                self.config.consumer_group,
                self.config.consumer_name,
                {self.config.logs_stream: '>'},
                count=self.config.batch_size,
                block=100
            )
            
            if not messages:
                return 0
            
            processed_count = 0
            
            for stream_name, stream_messages in messages:
                for message_id, message_data in stream_messages:
                    try:
                        # Parse payload
                        payload_json = message_data.get(b'payload', b'{}')
                        payload = json.loads(payload_json)
                        
                        machine_id = payload.get('machine_id')
                        if not machine_id:
                            self.logger.warning(f"Log message missing machine_id: {message_id}")
                            self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                            continue
                        
                        # Create log snapshot
                        snapshot = LogSnapshot.from_payload(payload)
                        
                        # Get or create rolling window
                        if machine_id not in self.windows:
                            self.windows[machine_id] = RollingWindow(
                                self.config.window_size_seconds,
                                self.logger
                            )
                            self.stats['machines_tracked'] = len(self.windows)
                        
                        window = self.windows[machine_id]
                        window.add_logs(snapshot)
                        
                        # Acknowledge message
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                        
                        processed_count += 1
                        self.stats['logs_processed'] += 1
                        
                    except Exception as e:
                        self.logger.error(f"Error processing log message {message_id}: {e}")
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
            
            return processed_count

        except Exception as e:
            self.logger.error(f"Error reading logs stream: {e}")
            return 0

    def _process_network_stream(self) -> int:
        """
        Consume aiops:network events and feed the per-machine NetworkSecurityWindow.

        Returns:
            Number of messages processed.
        """
        try:
            messages = self.redis_client.xreadgroup(
                self.config.consumer_group,
                self.config.consumer_name,
                {self.config.network_stream: '>'},
                count=self.config.batch_size,
                block=50,
            )

            if not messages:
                return 0

            processed = 0
            for stream_name, stream_messages in messages:
                for message_id, message_data in stream_messages:
                    try:
                        payload_json = message_data.get(b'payload', b'{}')
                        payload = json.loads(payload_json)

                        machine_id = payload.get('machine_id')
                        if not machine_id:
                            self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                            continue

                        events = payload.get('network_events', [])

                        if machine_id not in self.net_windows:
                            self.net_windows[machine_id] = NetworkSecurityWindow(
                                self.config.window_size_seconds
                            )

                        self.net_windows[machine_id].add_events(events)

                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                        processed += 1

                    except Exception as exc:
                        self.logger.error(f"Error processing network message {message_id}: {exc}")
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)

            return processed

        except Exception as exc:
            self.logger.error(f"Error reading network stream: {exc}")
            return 0

    def _compute_features(
        self,
        machine_id: str,
        current_snapshot: MetricsSnapshot,
        window: RollingWindow
    ) -> Optional[FeatureVector]:
        """
        Compute enriched feature vector.
        
        Args:
            machine_id: Machine identifier
            current_snapshot: Current metrics snapshot
            window: Rolling window for the machine
        
        Returns:
            FeatureVector or None if insufficient data
        """
        try:
            # Need at least 2 samples for meaningful features
            if window.get_window_size() < 2:
                return None
            
            # Compute rolling statistics
            rolling_stats = window.compute_rolling_stats()
            
            # Compute rate of change
            rate_of_change = window.compute_rate_of_change(current_snapshot)
            
            # Compute network rates
            network_rates = window.compute_network_rate(current_snapshot)
            
            # Compute system pressure: (cpu * memory) / 100
            system_pressure = (current_snapshot.cpu_percent * current_snapshot.memory_percent) / 100.0
            
            # Compute log counters
            log_counters = window.compute_log_counters()
            
            # Create feature vector
            features = FeatureVector(
                machine_id=machine_id,
                timestamp=current_snapshot.timestamp,
                cpu_percent=current_snapshot.cpu_percent,
                memory_percent=current_snapshot.memory_percent,
                disk_percent=current_snapshot.disk_percent,
                cpu_mean=rolling_stats['cpu_mean'],
                cpu_std=rolling_stats['cpu_std'],
                memory_mean=rolling_stats['memory_mean'],
                memory_std=rolling_stats['memory_std'],
                cpu_rate_of_change=rate_of_change['cpu_rate_of_change'],
                memory_rate_of_change=rate_of_change['memory_rate_of_change'],
                network_send_rate=network_rates['network_send_rate'],
                network_recv_rate=network_rates['network_recv_rate'],
                system_pressure=system_pressure,
                failed_login_count=log_counters['failed_login_count'],
                error_log_count=log_counters['error_log_count'],
                warning_log_count=log_counters['warning_log_count'],
                window_size=window.get_window_size(),
                **self._get_security_features(machine_id),
            )

            return features
            
        except Exception as e:
            self.logger.error(f"Error computing features for {machine_id}: {e}")
            return None

    def _get_security_features(self, machine_id: str) -> Dict[str, Any]:
        """
        Return computed security features for a machine, or safe zero-defaults
        when no network data is available yet.
        """
        net_win = self.net_windows.get(machine_id)
        if net_win is None:
            return {
                'unique_ports_contacted': 0,
                'connection_attempt_rate': 0.0,
                'failed_connection_ratio': 0.0,
                'sequential_port_score': 0.0,
                'short_connection_ratio': 0.0,
                'sensitive_port_access_count': 0,
            }
        return net_win.compute_security_features()

    def _publish_features(self, features: FeatureVector):
        """
        Publish feature vector to Redis stream.
        
        Args:
            features: Feature vector to publish
        """
        try:
            # Convert to dict and then JSON
            feature_dict = features.to_dict()
            payload = {'payload': json.dumps(feature_dict)}
            
            # Add to features stream
            stream_id = self.redis_client.xadd(
                self.config.features_stream,
                payload,
                maxlen=10000,
                approximate=True
            )
            
            self.logger.debug(
                f"Published features for {features.machine_id} | "
                f"pressure={features.system_pressure:.2f} | "
                f"errors={features.error_log_count}"
            )
            
        except Exception as e:
            self.logger.error(f"Error publishing features: {e}")
    
    def _log_statistics(self):
        """Log service statistics."""
        self.logger.info(
            f"Statistics | "
            f"Metrics: {self.stats['metrics_processed']} | "
            f"Logs: {self.stats['logs_processed']} | "
            f"Features: {self.stats['features_published']} | "
            f"Machines: {self.stats['machines_tracked']}"
        )


# ============================================================================
# Main Entry Point
# ============================================================================

def main():
    """Main entry point."""
    print("="*80)
    print("AIOps Feature Engineering Service")
    print("="*80)
    
    try:
        service = FeatureEngineeringService(config_path="config.json")
        service.start()
        
    except KeyboardInterrupt:
        print("\nShutdown requested by user")
        if 'service' in locals():
            service.stop()
    except Exception as e:
        print(f"Fatal error: {e}")
        logging.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
