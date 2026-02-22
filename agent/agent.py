"""
AIOps Windows Monitoring Agent

A production-grade Windows monitoring agent that collects system metrics,
process information, network data, and Windows Event Logs, then streams
them securely to a central FastAPI backend.

Features:
- Multi-threaded architecture for concurrent data collection
- Thread-safe internal queue for data buffering
- SQLite-based persistence for fault tolerance
- Automatic retry logic when backend is unreachable
- Windows Event Log monitoring (Security, System, Application)
- Low CPU overhead with configurable collection intervals
- Graceful shutdown handling
"""

import json
import logging
import os
import queue
import signal
import sqlite3
import sys
import threading
import time
from datetime import datetime
from typing import Dict, Any, List, Optional
from contextlib import contextmanager

import psutil
import requests

from network_collector import NetworkSecurityCollector

# Windows-specific imports
try:
    import win32evtlog
    import win32evtlogutil
    import win32security
    import win32con
    WINDOWS_EVENT_LOGS_AVAILABLE = True
except ImportError:
    WINDOWS_EVENT_LOGS_AVAILABLE = False
    print("WARNING: pywin32 not available. Windows Event Log monitoring disabled.")


# ============================================================================
# Configuration Management
# ============================================================================

class AgentConfig:
    """Manages agent configuration loaded from config.json."""
    
    def __init__(self, config_path: str = "config.json"):
        """Load configuration from JSON file."""
        self.config_path = config_path
        self.config = self._load_config()
        self._validate_config()
    
    def _load_config(self) -> Dict[str, Any]:
        """Load configuration from file."""
        if not os.path.exists(self.config_path):
            raise FileNotFoundError(
                f"Configuration file not found: {self.config_path}\\n"
                f"Please copy config.json.example to config.json and update it."
            )
        
        with open(self.config_path, 'r') as f:
            return json.load(f)
    
    def _validate_config(self):
        """Validate required configuration fields."""
        required_fields = ['backend_url', 'api_key', 'machine_id']
        missing = [f for f in required_fields if f not in self.config]
        if missing:
            raise ValueError(f"Missing required config fields: {missing}")
    
    def get(self, key: str, default=None):
        """Get configuration value."""
        return self.config.get(key, default)
    
    @property
    def backend_url(self) -> str:
        return self.config['backend_url'].rstrip('/')
    
    @property
    def api_key(self) -> str:
        return self.config['api_key']
    
    @property
    def machine_id(self) -> str:
        return self.config['machine_id']
    
    @property
    def collection_interval(self) -> int:
        return self.config.get('collection_interval', 15)
    
    @property
    def batch_send_interval(self) -> int:
        return self.config.get('batch_send_interval', 15)
    
    @property
    def buffer_db_path(self) -> str:
        return self.config.get('buffer_db_path', 'agent_buffer.db')
    
    @property
    def max_buffer_size_mb(self) -> int:
        return self.config.get('max_buffer_size_mb', 100)
    
    @property
    def retry_interval(self) -> int:
        return self.config.get('retry_interval', 30)
    
    @property
    def max_batch_size(self) -> int:
        return self.config.get('max_batch_size', 50)


# ============================================================================
# Logging Configuration
# ============================================================================

def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """Configure structured logging."""
    logging.basicConfig(
        level=getattr(logging, log_level.upper(), logging.INFO),
        format='%(asctime)s - %(name)s - %(levelname)s - [%(threadName)s] - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler('agent.log', mode='a')
        ]
    )
    return logging.getLogger('aiops.agent')


# ============================================================================
# SQLite Buffer for Fault Tolerance
# ============================================================================

class BufferDatabase:
    """SQLite-based buffer for storing unsent payloads."""
    
    def __init__(self, db_path: str, max_size_mb: int = 100):
        """Initialize buffer database."""
        self.db_path = db_path
        self.max_size_mb = max_size_mb
        self.lock = threading.Lock()
        self._init_db()
    
    def _init_db(self):
        """Create database schema if not exists."""
        with self._get_connection() as conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS buffer (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    payload_type TEXT NOT NULL,
                    payload_data TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    retry_count INTEGER DEFAULT 0
                )
            ''')
            conn.execute('''
                CREATE INDEX IF NOT EXISTS idx_created_at 
                ON buffer(created_at)
            ''')
            conn.commit()
    
    @contextmanager
    def _get_connection(self):
        """Get database connection with context manager."""
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        try:
            yield conn
        finally:
            conn.close()
    
    def add_payload(self, payload_type: str, payload_data: Dict[str, Any]) -> bool:
        """
        Add payload to buffer.
        
        Args:
            payload_type: Type of payload ('metrics' or 'logs')
            payload_data: The payload dictionary
        
        Returns:
            True if added successfully, False otherwise
        """
        try:
            with self.lock:
                # Check database size
                if self._get_db_size_mb() >= self.max_size_mb:
                    # Remove oldest entries to make space
                    self._cleanup_old_entries(percent=20)
                
                with self._get_connection() as conn:
                    conn.execute(
                        'INSERT INTO buffer (payload_type, payload_data, created_at) VALUES (?, ?, ?)',
                        (payload_type, json.dumps(payload_data), time.time())
                    )
                    conn.commit()
                return True
        except Exception as e:
            logging.error(f"Failed to add payload to buffer: {e}")
            return False
    
    def get_pending_payloads(self, limit: int = 50) -> List[tuple]:
        """
        Get pending payloads from buffer.
        
        Returns:
            List of tuples: (id, payload_type, payload_data, created_at, retry_count)
        """
        try:
            with self.lock:
                with self._get_connection() as conn:
                    cursor = conn.execute(
                        'SELECT id, payload_type, payload_data, created_at, retry_count '
                        'FROM buffer ORDER BY created_at ASC LIMIT ?',
                        (limit,)
                    )
                    return cursor.fetchall()
        except Exception as e:
            logging.error(f"Failed to get pending payloads: {e}")
            return []
    
    def remove_payload(self, payload_id: int):
        """Remove payload from buffer after successful send."""
        try:
            with self.lock:
                with self._get_connection() as conn:
                    conn.execute('DELETE FROM buffer WHERE id = ?', (payload_id,))
                    conn.commit()
        except Exception as e:
            logging.error(f"Failed to remove payload {payload_id}: {e}")
    
    def increment_retry_count(self, payload_id: int):
        """Increment retry count for a payload."""
        try:
            with self.lock:
                with self._get_connection() as conn:
                    conn.execute(
                        'UPDATE buffer SET retry_count = retry_count + 1 WHERE id = ?',
                        (payload_id,)
                    )
                    conn.commit()
        except Exception as e:
            logging.error(f"Failed to increment retry count for {payload_id}: {e}")
    
    def get_buffer_stats(self) -> Dict[str, Any]:
        """Get buffer statistics."""
        try:
            with self.lock:
                with self._get_connection() as conn:
                    cursor = conn.execute('SELECT COUNT(*), payload_type FROM buffer GROUP BY payload_type')
                    counts = {row[1]: row[0] for row in cursor.fetchall()}
                    
                    total = sum(counts.values())
                    size_mb = self._get_db_size_mb()
                    
                    return {
                        'total': total,
                        'metrics': counts.get('metrics', 0),
                        'logs': counts.get('logs', 0),
                        'size_mb': size_mb
                    }
        except Exception as e:
            logging.error(f"Failed to get buffer stats: {e}")
            return {'total': 0, 'metrics': 0, 'logs': 0, 'size_mb': 0}
    
    def _get_db_size_mb(self) -> float:
        """Get database file size in MB."""
        try:
            if os.path.exists(self.db_path):
                return os.path.getsize(self.db_path) / (1024 * 1024)
            return 0.0
        except:
            return 0.0
    
    def _cleanup_old_entries(self, percent: int = 20):
        """Remove oldest entries to free up space."""
        try:
            with self._get_connection() as conn:
                # Calculate how many to remove
                cursor = conn.execute('SELECT COUNT(*) FROM buffer')
                total = cursor.fetchone()[0]
                to_remove = max(1, int(total * percent / 100))
                
                # Remove oldest entries
                conn.execute(
                    'DELETE FROM buffer WHERE id IN ('
                    '  SELECT id FROM buffer ORDER BY created_at ASC LIMIT ?'
                    ')',
                    (to_remove,)
                )
                conn.commit()
                logging.info(f"Cleaned up {to_remove} old buffer entries")
        except Exception as e:
            logging.error(f"Failed to cleanup old entries: {e}")


# ============================================================================
# System Metrics Collector
# ============================================================================

class MetricsCollector:
    """Collects system metrics using psutil."""
    
    def __init__(self, machine_id: str):
        """Initialize metrics collector."""
        self.machine_id = machine_id
        self.logger = logging.getLogger('aiops.agent.metrics')
    
    def collect_metrics(self) -> Dict[str, Any]:
        """
        Collect comprehensive system metrics.
        
        Returns:
            Dictionary containing all system metrics
        """
        try:
            metrics = {
                'machine_id': self.machine_id,
                'timestamp': time.time(),
                'metrics': {
                    'cpu_percent': self._get_cpu_metrics(),
                    'memory_percent': self._get_memory_metrics()['percent'],
                    'disk_percent': self._get_disk_metrics()['percent'],
                    'network_bytes_sent': self._get_network_metrics()['bytes_sent'],
                    'network_bytes_recv': self._get_network_metrics()['bytes_recv'],
                    'custom_metrics': {
                        'cpu_per_core': self._get_cpu_per_core(),
                        'memory_details': self._get_memory_metrics(),
                        'disk_details': self._get_disk_metrics(),
                        'network_details': self._get_network_metrics(),
                        'system_uptime': self._get_system_uptime(),
                        'load_average': self._get_load_average()
                    }
                }
            }
            return metrics
        except Exception as e:
            self.logger.error(f"Error collecting metrics: {e}")
            return None
    
    def _get_cpu_metrics(self) -> float:
        """Get overall CPU usage percentage."""
        try:
            return psutil.cpu_percent(interval=1)
        except:
            return 0.0
    
    def _get_cpu_per_core(self) -> List[float]:
        """Get per-core CPU usage."""
        try:
            return psutil.cpu_percent(interval=1, percpu=True)
        except:
            return []
    
    def _get_memory_metrics(self) -> Dict[str, Any]:
        """Get memory usage metrics."""
        try:
            mem = psutil.virtual_memory()
            return {
                'percent': mem.percent,
                'total_gb': round(mem.total / (1024**3), 2),
                'available_gb': round(mem.available / (1024**3), 2),
                'used_gb': round(mem.used / (1024**3), 2)
            }
        except:
            return {'percent': 0.0}
    
    def _get_disk_metrics(self) -> Dict[str, Any]:
        """Get disk usage metrics."""
        try:
            disk = psutil.disk_usage('C:\\')
            return {
                'percent': disk.percent,
                'total_gb': round(disk.total / (1024**3), 2),
                'used_gb': round(disk.used / (1024**3), 2),
                'free_gb': round(disk.free / (1024**3), 2)
            }
        except:
            return {'percent': 0.0}
    
    def _get_network_metrics(self) -> Dict[str, Any]:
        """Get network I/O metrics."""
        try:
            net = psutil.net_io_counters()
            return {
                'bytes_sent': net.bytes_sent,
                'bytes_recv': net.bytes_recv,
                'packets_sent': net.packets_sent,
                'packets_recv': net.packets_recv,
                'errors_in': net.errin,
                'errors_out': net.errout
            }
        except:
            return {'bytes_sent': 0, 'bytes_recv': 0}
    
    def _get_system_uptime(self) -> float:
        """Get system uptime in seconds."""
        try:
            return time.time() - psutil.boot_time()
        except:
            return 0.0
    
    def _get_load_average(self) -> Optional[List[float]]:
        """Get load average (if available on Windows via compatibility layer)."""
        try:
            # Load average is not natively available on Windows
            # Return CPU count and usage as approximation
            cpu_count = psutil.cpu_count()
            cpu_percent = psutil.cpu_percent(interval=0.1)
            return [cpu_percent / 100.0 * cpu_count]
        except:
            return None
    
    def _get_local_ip(self) -> str:
        """Get the local IP address of the machine."""
        try:
            import socket
            # Create a socket and connect to a public DNS to determine local IP
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            local_ip = s.getsockname()[0]
            s.close()
            return local_ip
        except:
            try:
                # Fallback: get hostname IP
                import socket
                return socket.gethostbyname(socket.gethostname())
            except:
                return "unknown"
    
    def collect_process_snapshot(self) -> List[Dict[str, Any]]:
        """
        Collect snapshot of running processes.
        
        Returns:
            List of process dictionaries
        """
        processes = []
        try:
            for proc in psutil.process_iter(['pid', 'name', 'cpu_percent', 'memory_percent', 'status']):
                try:
                    pinfo = proc.info
                    processes.append({
                        'pid': pinfo['pid'],
                        'name': pinfo['name'],
                        'cpu_percent': round(pinfo['cpu_percent'] or 0.0, 2),
                        'memory_percent': round(pinfo['memory_percent'] or 0.0, 2),
                        'status': pinfo['status']
                    })
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
        except Exception as e:
            self.logger.error(f"Error collecting process snapshot: {e}")
        
        return processes[:100]  # Limit to top 100 processes
    
    def collect_network_connections(self) -> List[Dict[str, Any]]:
        """
        Collect active network connections.
        
        Returns:
            List of connection dictionaries
        """
        connections = []
        try:
            for conn in psutil.net_connections(kind='inet'):
                try:
                    connections.append({
                        'local_addr': f"{conn.laddr.ip}:{conn.laddr.port}" if conn.laddr else None,
                        'remote_addr': f"{conn.raddr.ip}:{conn.raddr.port}" if conn.raddr else None,
                        'status': conn.status,
                        'pid': conn.pid
                    })
                except (AttributeError, IndexError):
                    continue
        except Exception as e:
            self.logger.error(f"Error collecting network connections: {e}")
        
        return connections[:100]  # Limit to 100 connections


# ============================================================================
# Windows Event Log Collector
# ============================================================================

class WindowsEventLogCollector:
    """Collects Windows Event Logs."""
    
    # Event IDs of interest
    EVENT_IDS_OF_INTEREST = {
        4624: "Successful Login",
        4625: "Failed Login",
        4688: "Process Creation",
        4689: "Process Termination",
        4672: "Special Privileges Assigned",
        1074: "System Shutdown",
        6005: "Event Log Service Started",
        6006: "Event Log Service Stopped",
        7045: "Service Installed"
    }
    
    def __init__(self, machine_id: str):
        """Initialize event log collector."""
        self.machine_id = machine_id
        self.logger = logging.getLogger('aiops.agent.eventlog')
        self.last_read_times = {}
        
        if not WINDOWS_EVENT_LOGS_AVAILABLE:
            self.logger.warning("Windows Event Log monitoring not available")
    
    def collect_event_logs(self) -> List[Dict[str, Any]]:
        """
        Collect Windows Event Logs from Security, System, and Application logs.
        
        Returns:
            List of log entry dictionaries
        """
        if not WINDOWS_EVENT_LOGS_AVAILABLE:
            return []
        
        all_logs = []
        log_types = ['Security', 'System', 'Application']
        
        for log_type in log_types:
            try:
                logs = self._read_event_log(log_type)
                all_logs.extend(logs)
            except Exception as e:
                self.logger.error(f"Error reading {log_type} event log: {e}")
        
        return all_logs
    
    def _read_event_log(self, log_type: str, max_records: int = 50) -> List[Dict[str, Any]]:
        """
        Read events from a specific Windows Event Log.
        
        Args:
            log_type: Type of log ('Security', 'System', 'Application')
            max_records: Maximum number of records to read
        
        Returns:
            List of log entries
        """
        logs = []
        
        try:
            hand = win32evtlog.OpenEventLog(None, log_type)
            flags = win32evtlog.EVENTLOG_BACKWARDS_READ | win32evtlog.EVENTLOG_SEQUENTIAL_READ
            
            # Get current time for tracking
            current_time = time.time()
            last_read = self.last_read_times.get(log_type, current_time - 60)
            
            records_read = 0
            events = win32evtlog.ReadEventLog(hand, flags, 0)
            
            for event in events:
                if records_read >= max_records:
                    break
                
                # Convert event time to timestamp
                event_time = event.TimeGenerated.timestamp() if hasattr(event.TimeGenerated, 'timestamp') else time.time()
                
                # Only collect events since last read
                if event_time <= last_read:
                    break
                
                # Filter for events of interest
                event_id = event.EventID & 0xFFFF  # Mask to get actual event ID
                
                if log_type == 'Security' and event_id not in [4624, 4625, 4688]:
                    continue
                
                log_entry = {
                    'log_type': log_type,
                    'event_id': event_id,
                    'event_name': self.EVENT_IDS_OF_INTEREST.get(event_id, 'Unknown'),
                    'source': event.SourceName,
                    'time_generated': event_time,
                    'computer': event.ComputerName,
                    'level': self._get_event_level(event.EventType),
                    'category': event.EventCategory,
                    'message': self._get_event_message(event)
                }
                
                logs.append(log_entry)
                records_read += 1
            
            win32evtlog.CloseEventLog(hand)
            
            # Update last read time
            self.last_read_times[log_type] = current_time
            
        except Exception as e:
            self.logger.error(f"Error reading {log_type} event log: {e}")
        
        return logs
    
    def _get_event_level(self, event_type: int) -> str:
        """Convert Windows event type to log level."""
        level_map = {
            win32con.EVENTLOG_ERROR_TYPE: 'ERROR',
            win32con.EVENTLOG_WARNING_TYPE: 'WARNING',
            win32con.EVENTLOG_INFORMATION_TYPE: 'INFO',
            win32con.EVENTLOG_AUDIT_SUCCESS: 'INFO',
            win32con.EVENTLOG_AUDIT_FAILURE: 'WARNING'
        }
        return level_map.get(event_type, 'INFO')
    
    def _get_event_message(self, event) -> str:
        """Extract event message."""
        try:
            message = win32evtlogutil.SafeFormatMessage(event, None)
            return message[:500] if message else "No message"
        except:
            return "Unable to format message"


# ============================================================================
# Main Agent Class
# ============================================================================

class AIOpsAgent:
    """Main agent orchestrator with multi-threaded architecture."""
    
    def __init__(self, config_path: str = "config.json"):
        """Initialize the agent."""
        # Load configuration
        self.config = AgentConfig(config_path)
        
        # Setup logging
        self.logger = setup_logging(self.config.get('log_level', 'INFO'))
        self.logger.info(f"Initializing AIOps Agent for machine: {self.config.machine_id}")
        
        # Initialize components
        self.buffer_db = BufferDatabase(
            self.config.buffer_db_path,
            self.config.max_buffer_size_mb
        )
        self.metrics_collector = MetricsCollector(self.config.machine_id)
        self.event_log_collector = WindowsEventLogCollector(self.config.machine_id)
        self.network_security_collector = NetworkSecurityCollector(self.config.machine_id)
        
        # Thread-safe queue for data collection
        self.data_queue = queue.Queue(maxsize=1000)
        
        # Control flags
        self.running = False
        self.threads = []
        
        # Statistics
        self.stats = {
            'metrics_collected': 0,
            'logs_collected': 0,
            'payloads_sent': 0,
            'send_failures': 0,
            'buffer_usage': 0
        }
        self.stats_lock = threading.Lock()
    
    def start(self):
        """Start the agent and all worker threads."""
        self.running = True
        self.logger.info("Starting AIOps Agent...")
        
        # Start worker threads
        self.threads = [
            threading.Thread(target=self._metrics_collector_worker, name="MetricsCollector", daemon=True),
            threading.Thread(target=self._log_collector_worker, name="LogCollector", daemon=True),
            threading.Thread(target=self._process_network_worker, name="ProcessNetworkMonitor", daemon=True),
            threading.Thread(target=self._network_security_worker, name="NetworkSecurity", daemon=True),
            threading.Thread(target=self._sender_worker, name="Sender", daemon=True),
            threading.Thread(target=self._stats_reporter, name="StatsReporter", daemon=True)
        ]
        
        for thread in self.threads:
            thread.start()
            self.logger.info(f"Started thread: {thread.name}")
        
        self.logger.info(f"Agent started successfully. Collection interval: {self.config.collection_interval}s")
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def stop(self):
        """Stop the agent gracefully."""
        self.logger.info("Stopping AIOps Agent...")
        self.running = False
        
        # Wait for threads to finish
        for thread in self.threads:
            thread.join(timeout=5)
        
        self.logger.info("Agent stopped successfully")
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.stop()
        sys.exit(0)
    
    def _metrics_collector_worker(self):
        """Worker thread for collecting system metrics."""
        self.logger.info("Metrics collector worker started")
        
        while self.running:
            try:
                # Collect metrics
                metrics = self.metrics_collector.collect_metrics()
                
                if metrics:
                    # Add source IP to metrics
                    metrics['source_ip'] = self.metrics_collector._get_local_ip()
                    # Add to queue
                    try:
                        self.data_queue.put(('metrics', metrics), block=False)
                        with self.stats_lock:
                            self.stats['metrics_collected'] += 1
                    except queue.Full:
                        self.logger.warning("Data queue full, dropping metrics")
                
                # Sleep for collection interval
                time.sleep(self.config.collection_interval)
                
            except Exception as e:
                self.logger.error(f"Error in metrics collector: {e}")
                time.sleep(5)
    
    def _log_collector_worker(self):
        """Worker thread for collecting Windows Event Logs."""
        self.logger.info("Log collector worker started")
        
        if not self.config.get('enable_event_logs', True):
            self.logger.info("Event log collection disabled in config")
            return
        
        while self.running:
            try:
                # Collect event logs
                logs = self.event_log_collector.collect_event_logs()
                
                if logs:
                    # Create log payload
                    local_ip = self.metrics_collector._get_local_ip()
                    log_payload = {
                        'machine_id': self.config.machine_id,
                        'timestamp': time.time(),
                        'logs': [
                            {
                                'level': log['level'],
                                'message': f"[{log['event_name']}] {log['message']}",
                                'source': f"{log['log_type']}/{log['source']}",
                                'additional_data': {
                                    'event_id': log['event_id'],
                                    'computer': log['computer'],
                                    'time_generated': log['time_generated'],
                                    'source_ip': local_ip
                                }
                            }
                            for log in logs
                        ]
                    }
                    
                    # Add to queue
                    try:
                        self.data_queue.put(('logs', log_payload), block=False)
                        with self.stats_lock:
                            self.stats['logs_collected'] += len(logs)
                    except queue.Full:
                        self.logger.warning("Data queue full, dropping logs")
                
                # Sleep for collection interval
                time.sleep(self.config.collection_interval)
                
            except Exception as e:
                self.logger.error(f"Error in log collector: {e}")
                time.sleep(5)
    
    def _process_network_worker(self):
        """Worker thread for monitoring processes and network connections."""
        self.logger.info("Process/Network monitor worker started")
        
        if not self.config.get('enable_process_monitoring', True):
            self.logger.info("Process monitoring disabled in config")
            return
        
        # Collect less frequently (every 5 intervals)
        collection_counter = 0
        
        while self.running:
            try:
                collection_counter += 1
                
                # Collect every 5th interval to reduce overhead
                if collection_counter >= 5:
                    # Collect process snapshot
                    processes = self.metrics_collector.collect_process_snapshot()
                    
                    if processes:
                        # Create log payload with process info
                        local_ip = self.metrics_collector._get_local_ip()
                        process_payload = {
                            'machine_id': self.config.machine_id,
                            'timestamp': time.time(),
                            'logs': [
                                {
                                    'level': 'INFO',
                                    'message': f"Process snapshot: {len(processes)} processes",
                                    'source': 'ProcessMonitor',
                                    'additional_data': {
                                        'process_count': len(processes),
                                        'top_processes': processes[:20],  # Top 20 by order
                                        'source_ip': local_ip
                                    }
                                }
                            ]
                        }
                        
                        try:
                            self.data_queue.put(('logs', process_payload), block=False)
                        except queue.Full:
                            self.logger.warning("Data queue full, dropping process data")
                    
                    # Collect network connections if enabled
                    if self.config.get('enable_network_monitoring', True):
                        connections = self.metrics_collector.collect_network_connections()
                        
                        if connections:
                            local_ip = self.metrics_collector._get_local_ip()
                            network_payload = {
                                'machine_id': self.config.machine_id,
                                'timestamp': time.time(),
                                'logs': [
                                    {
                                        'level': 'INFO',
                                        'message': f"Network connections: {len(connections)} active",
                                        'source': 'NetworkMonitor',
                                        'additional_data': {
                                            'connection_count': len(connections),
                                            'connections': connections[:50],  # Top 50
                                            'source_ip': local_ip
                                        }
                                    }
                                ]
                            }
                            
                            try:
                                self.data_queue.put(('logs', network_payload), block=False)
                            except queue.Full:
                                self.logger.warning("Data queue full, dropping network data")
                    
                    collection_counter = 0
                
                # Sleep for collection interval
                time.sleep(self.config.collection_interval)
                
            except Exception as e:
                self.logger.error(f"Error in process/network monitor: {e}")
                time.sleep(5)
    
    def _network_security_worker(self):
        """Worker thread for collecting network security telemetry."""
        self.logger.info("Network security collector worker started")

        if not self.config.get('enable_network_monitoring', True):
            self.logger.info("Network monitoring disabled in config")
            return

        # Collect every 30 s — lightweight, state-diffed, low overhead
        collection_interval = self.config.get('network_security_interval', 30)

        while self.running:
            try:
                events = self.network_security_collector.collect_all()

                if events:
                    payload = {
                        'machine_id': self.config.machine_id,
                        'timestamp': time.time(),
                        'network_events': events,
                    }
                    try:
                        self.data_queue.put(('network', payload), block=False)
                    except queue.Full:
                        self.logger.warning("Data queue full, dropping network security data")

                time.sleep(collection_interval)

            except Exception as exc:
                self.logger.error(f"Error in network security worker: {exc}")
                time.sleep(10)

    def _sender_worker(self):
        """Worker thread for sending data to backend."""
        self.logger.info("Sender worker started")
        
        batch = {'metrics': [], 'logs': [], 'network': []}
        last_send_time = time.time()
        
        while self.running:
            try:
                # Try to get data from queue (non-blocking with timeout)
                try:
                    data_type, payload = self.data_queue.get(timeout=1)
                    
                    # Add to batch
                    batch[data_type].append(payload)
                    
                except queue.Empty:
                    pass
                
                # Check if it's time to send
                current_time = time.time()
                should_send = (
                    (current_time - last_send_time >= self.config.batch_send_interval) or
                    (len(batch['metrics']) + len(batch['logs']) >= self.config.max_batch_size)
                )
                
                if should_send and (batch['metrics'] or batch['logs'] or batch['network']):
                    # Send batched data
                    self._send_batch(batch)

                    # Reset batch
                    batch = {'metrics': [], 'logs': [], 'network': []}
                    last_send_time = current_time
                
                # Also try to send buffered data
                if current_time - last_send_time >= self.config.retry_interval:
                    self._send_buffered_data()
                
            except Exception as e:
                self.logger.error(f"Error in sender worker: {e}")
                time.sleep(5)
    
    def _send_batch(self, batch: Dict[str, List[Dict]]):
        """Send batch of data to backend."""
        headers = {
            'X-API-Key': self.config.api_key,
            'Content-Type': 'application/json'
        }
        
        # Send metrics
        for metrics_payload in batch['metrics']:
            success = self._send_payload('metrics', metrics_payload, headers)
            if not success:
                # Buffer for later retry
                self.buffer_db.add_payload('metrics', metrics_payload)
        
        # Send logs
        for logs_payload in batch['logs']:
            success = self._send_payload('logs', logs_payload, headers)
            if not success:
                # Buffer for later retry
                self.buffer_db.add_payload('logs', logs_payload)

        # Send network security events (best-effort, not buffered — telemetry can be lost)
        for net_payload in batch.get('network', []):
            self._send_payload('network', net_payload, headers)
    
    def _send_payload(self, payload_type: str, payload: Dict, headers: Dict) -> bool:
        """
        Send a single payload to backend.
        
        Returns:
            True if sent successfully, False otherwise
        """
        endpoint = f"{self.config.backend_url}/api/v1/ingest/{payload_type}"
        
        try:
            response = requests.post(
                endpoint,
                json=payload,
                headers=headers,
                timeout=10
            )
            
            if response.status_code in [200, 201]:
                with self.stats_lock:
                    self.stats['payloads_sent'] += 1
                self.logger.debug(f"Successfully sent {payload_type} payload")
                return True
            else:
                self.logger.warning(
                    f"Failed to send {payload_type}: {response.status_code} - {response.text[:100]}"
                )
                with self.stats_lock:
                    self.stats['send_failures'] += 1
                return False
                
        except requests.exceptions.RequestException as e:
            self.logger.warning(f"Network error sending {payload_type}: {e}")
            with self.stats_lock:
                self.stats['send_failures'] += 1
            return False
    
    def _send_buffered_data(self):
        """Attempt to send buffered data from SQLite."""
        pending = self.buffer_db.get_pending_payloads(limit=20)
        
        if not pending:
            return
        
        self.logger.info(f"Attempting to send {len(pending)} buffered payloads")
        
        headers = {
            'X-API-Key': self.config.api_key,
            'Content-Type': 'application/json'
        }
        
        for payload_id, payload_type, payload_data_str, created_at, retry_count in pending:
            try:
                payload = json.loads(payload_data_str)
                success = self._send_payload(payload_type, payload, headers)
                
                if success:
                    # Remove from buffer
                    self.buffer_db.remove_payload(payload_id)
                    self.logger.debug(f"Sent buffered payload {payload_id}")
                else:
                    # Increment retry count
                    self.buffer_db.increment_retry_count(payload_id)
                    
                    # Remove if too many retries
                    if retry_count >= 10:
                        self.buffer_db.remove_payload(payload_id)
                        self.logger.warning(f"Dropping payload {payload_id} after {retry_count} retries")
                        
            except Exception as e:
                self.logger.error(f"Error sending buffered payload {payload_id}: {e}")
    
    def _stats_reporter(self):
        """Worker thread for periodic statistics reporting."""
        self.logger.info("Stats reporter worker started")
        
        while self.running:
            try:
                time.sleep(60)  # Report every minute
                
                buffer_stats = self.buffer_db.get_buffer_stats()
                
                with self.stats_lock:
                    self.stats['buffer_usage'] = buffer_stats['total']
                    
                    self.logger.info(
                        f"Statistics | Metrics: {self.stats['metrics_collected']} | "
                        f"Logs: {self.stats['logs_collected']} | "
                        f"Sent: {self.stats['payloads_sent']} | "
                        f"Failed: {self.stats['send_failures']} | "
                        f"Buffered: {self.stats['buffer_usage']} ({buffer_stats['size_mb']:.2f} MB)"
                    )
                    
            except Exception as e:
                self.logger.error(f"Error in stats reporter: {e}")


# ============================================================================
# Main Entry Point
# ============================================================================

def main():
    """Main entry point for the agent."""
    print("="*80)
    print("AIOps Windows Monitoring Agent")
    print("="*80)
    
    try:
        # Initialize and start agent
        agent = AIOpsAgent(config_path="config.json")
        agent.start()
        
        # Keep main thread alive
        while agent.running:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\\nShutdown requested by user")
        if 'agent' in locals():
            agent.stop()
    except Exception as e:
        print(f"Fatal error: {e}")
        logging.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
