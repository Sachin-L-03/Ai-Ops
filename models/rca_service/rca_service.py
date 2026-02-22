#!/usr/bin/env python3
"""
Real-time AI Root Cause Analysis (RCA) Service for AIOps Platform
Continuously consumes anomaly events, gathers context, and performs AI-powered RCA using Google Gemini.
"""

import json
import logging
import sys
import time
import traceback
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
import redis
from google import genai

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('rca_service.log')
    ]
)
logger = logging.getLogger(__name__)


class ConfigManager:
    """Manages configuration loading and validation."""
    
    def __init__(self, config_path: str = "config.json"):
        self.config_path = config_path
        self.config = self._load_config()
        self._validate_config()
    
    def _load_config(self) -> Dict:
        """Load configuration from JSON file."""
        try:
            with open(self.config_path, 'r') as f:
                config = json.load(f)
            logger.info(f"Configuration loaded from {self.config_path}")
            return config
        except FileNotFoundError:
            logger.error(f"Configuration file {self.config_path} not found")
            raise
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in configuration file: {e}")
            raise
    
    def _validate_config(self):
        """Validate required configuration fields."""
        required_fields = [
            ('redis', 'host'),
            ('redis', 'port'),
            ('streams', 'anomalies'),
            ('streams', 'rca_output'),
            ('gemini', 'api_key'),
            ('gemini', 'model_name')
        ]
        
        for *path, field in required_fields:
            obj = self.config
            for key in path:
                obj = obj.get(key, {})
            if field not in obj:
                raise ValueError(f"Missing required config: {'.'.join([*path, field])}")
        
        # Validate API key is set
        if self.config['gemini']['api_key'] == "YOUR_GEMINI_API_KEY_HERE":
            raise ValueError("Please set your Gemini API key in config.json")
        
        logger.info("Configuration validated successfully")
    
    def get(self, *keys, default=None):
        """Get nested configuration value."""
        obj = self.config
        for key in keys:
            if isinstance(obj, dict):
                obj = obj.get(key, default)
            else:
                return default
        return obj


class ContextGatherer:
    """Gathers contextual telemetry from various Redis streams."""
    
    def __init__(self, redis_client: redis.Redis, config: ConfigManager):
        self.redis = redis_client
        self.config = config
    
    def gather_context(self, anomaly_data: Dict) -> Dict[str, Any]:
        """Gather all contextual information for an anomaly."""
        machine_id = anomaly_data.get('machine_id', 'unknown')
        timestamp = anomaly_data.get('timestamp', datetime.now().isoformat())
        
        logger.info(f"Gathering context for anomaly on machine {machine_id}")
        
        context = {
            'anomaly': anomaly_data,
            'features': self._get_feature_trends(machine_id, timestamp),
            'logs': self._get_log_intelligence(machine_id, timestamp),
            'anomaly_history': self._get_anomaly_history(machine_id, timestamp),
            'network': self._get_network_context(machine_id, timestamp),
        }
        
        return context
    
    def _get_feature_trends(self, machine_id: str, timestamp: str) -> Dict[str, Any]:
        """Fetch recent feature trends from aiops:features stream."""
        try:
            minutes = self.config.get('context_windows', 'features_minutes', default=30)
            lookback_time = datetime.fromisoformat(timestamp) - timedelta(minutes=minutes)
            lookback_ms = int(lookback_time.timestamp() * 1000)
            
            stream_name = self.config.get('streams', 'features')
            
            # Read recent entries from features stream
            entries = self.redis.xrevrange(stream_name, '+', f"{lookback_ms}-0", count=100)
            
            # Filter for this machine and aggregate statistics
            machine_features = []
            cpu_values = []
            memory_values = []
            network_values = []
            
            for entry_id, data in entries:
                if data.get('machine_id') == machine_id:
                    machine_features.append(data)
                    if 'cpu_percent' in data:
                        cpu_values.append(float(data['cpu_percent']))
                    if 'memory_percent' in data:
                        memory_values.append(float(data['memory_percent']))
                    if 'network_bytes_sent' in data:
                        network_values.append(float(data.get('network_bytes_sent', 0)))
            
            summary = {
                'total_samples': len(machine_features),
                'time_window_minutes': minutes,
                'cpu': self._compute_stats(cpu_values),
                'memory': self._compute_stats(memory_values),
                'network': self._compute_stats(network_values),
                'raw_samples': machine_features[-10:]  # Last 10 samples
            }
            
            logger.debug(f"Feature trends gathered: {summary['total_samples']} samples")
            return summary
            
        except Exception as e:
            logger.error(f"Error gathering feature trends: {e}")
            return {'error': str(e), 'total_samples': 0}
    
    def _get_log_intelligence(self, machine_id: str, timestamp: str) -> Dict[str, Any]:
        """Extract short-term log intelligence from aiops:logs stream."""
        try:
            minutes = self.config.get('context_windows', 'logs_minutes', default=10)
            lookback_time = datetime.fromisoformat(timestamp) - timedelta(minutes=minutes)
            lookback_ms = int(lookback_time.timestamp() * 1000)
            
            stream_name = self.config.get('streams', 'logs')
            
            # Read recent log entries
            entries = self.redis.xrevrange(stream_name, '+', f"{lookback_ms}-0", count=500)
            
            # Analyze log patterns
            failed_logins = 0
            error_logs = 0
            warning_logs = 0
            critical_logs = 0
            log_samples = []
            
            for entry_id, data in entries:
                if data.get('machine_id') == machine_id:
                    log_level = data.get('level', '').upper()
                    message = data.get('message', '')
                    
                    if 'failed' in message.lower() and 'login' in message.lower():
                        failed_logins += 1
                    
                    if log_level == 'ERROR':
                        error_logs += 1
                        log_samples.append(data)
                    elif log_level == 'WARNING':
                        warning_logs += 1
                    elif log_level == 'CRITICAL':
                        critical_logs += 1
                        log_samples.append(data)
            
            intelligence = {
                'time_window_minutes': minutes,
                'failed_login_attempts': failed_logins,
                'error_count': error_logs,
                'warning_count': warning_logs,
                'critical_count': critical_logs,
                'total_relevant_logs': failed_logins + error_logs + warning_logs + critical_logs,
                'sample_logs': log_samples[:5]  # Top 5 critical/error logs
            }
            
            logger.debug(f"Log intelligence gathered: {intelligence['total_relevant_logs']} relevant logs")
            return intelligence
            
        except Exception as e:
            logger.error(f"Error gathering log intelligence: {e}")
            return {'error': str(e), 'total_relevant_logs': 0}
    
    def _get_anomaly_history(self, machine_id: str, timestamp: str) -> Dict[str, int]:
        """Compute anomaly history signals for the machine."""
        try:
            stream_name = self.config.get('streams', 'anomalies')
            history_hours = self.config.get('context_windows', 'anomaly_history_hours', default=[1, 24])
            
            current_time = datetime.fromisoformat(timestamp)
            history = {}
            
            for hours in history_hours:
                lookback_time = current_time - timedelta(hours=hours)
                lookback_ms = int(lookback_time.timestamp() * 1000)
                
                # Count anomalies in this window
                entries = self.redis.xrevrange(stream_name, '+', f"{lookback_ms}-0", count=1000)
                count = sum(1 for _, data in entries if data.get('machine_id') == machine_id)
                
                history[f'last_{hours}h'] = count
            
            logger.debug(f"Anomaly history gathered: {history}")
            return history

        except Exception as e:
            logger.error(f"Error gathering anomaly history: {e}")
            return {'error': str(e)}

    def _get_network_context(self, machine_id: str, timestamp: str) -> Dict[str, Any]:
        """
        Summarise recent network security telemetry from aiops:network.

        Extracts the top source IPs, ports scanned, failure ratio, sensitive
        services touched, and whether a scan pattern was detected.
        """
        try:
            stream_name = self.config.get('streams', 'network', default='aiops:network')
            minutes = self.config.get('context_windows', 'logs_minutes', default=10)
            lookback_time = datetime.fromisoformat(timestamp) - timedelta(minutes=minutes)
            lookback_ms = int(lookback_time.timestamp() * 1000)

            entries = self.redis.xrevrange(stream_name, '+', f"{lookback_ms}-0", count=500)

            total_conns = 0
            failed_conns = 0
            ports_contacted: set = set()
            sensitive_services: set = set()
            src_ip_counts: Dict[str, int] = {}
            scan_pattern_detected = False

            for _, data in entries:
                if data.get('machine_id') != machine_id:
                    continue

                # Unpack the nested network_events array if present
                raw_events = data.get('network_events', '[]')
                try:
                    events = json.loads(raw_events) if isinstance(raw_events, (str, bytes)) else raw_events
                except Exception:
                    events = []

                for evt in events:
                    if not isinstance(evt, dict):
                        continue
                    if evt.get('event_type') not in ('connection_event', '', None):
                        continue

                    total_conns += 1

                    src_ip = evt.get('source_ip', 'unknown')
                    src_ip_counts[src_ip] = src_ip_counts.get(src_ip, 0) + 1

                    if evt.get('status') == 'failed':
                        failed_conns += 1

                    port = evt.get('dest_port')
                    if port:
                        ports_contacted.add(port)

                    if evt.get('is_sensitive_port'):
                        hint = evt.get('service_hint', str(port))
                        sensitive_services.add(hint)

            failed_ratio = round(failed_conns / total_conns, 3) if total_conns else 0.0
            top_src_ip = max(src_ip_counts, key=src_ip_counts.get) if src_ip_counts else 'N/A'

            # Detect sequential ports (port-scan heuristic)
            sorted_ports = sorted(ports_contacted)
            if len(sorted_ports) >= 5:
                seq_pairs = sum(
                    1 for i in range(1, len(sorted_ports))
                    if sorted_ports[i] - sorted_ports[i - 1] == 1
                )
                scan_pattern_detected = seq_pairs >= 4

            context = {
                'time_window_minutes': minutes,
                'total_connections': total_conns,
                'failed_connections': failed_conns,
                'failed_connection_ratio': failed_ratio,
                'unique_ports_contacted': len(ports_contacted),
                'top_source_ip': top_src_ip,
                'sensitive_services_touched': list(sensitive_services),
                'scan_pattern_detected': scan_pattern_detected,
                'top_ports_sample': sorted_ports[:20],
            }
            logger.debug(f"Network context gathered: {context}")
            return context

        except Exception as exc:
            logger.error(f"Error gathering network context: {exc}")
            return {'error': str(exc), 'total_connections': 0}
    
    def _compute_stats(self, values: List[float]) -> Dict[str, float]:
        """Compute basic statistics for a list of values."""
        if not values:
            return {'count': 0}
        
        return {
            'count': len(values),
            'min': round(min(values), 2),
            'max': round(max(values), 2),
            'avg': round(sum(values) / len(values), 2),
            'latest': round(values[0], 2) if values else None
        }


class GeminiRCAEngine:
    """Handles AI-powered root cause analysis using Google Gemini."""
    
    def __init__(self, config: ConfigManager):
        self.config = config
        self.api_key = config.get('gemini', 'api_key')
        self.model_name = config.get('gemini', 'model_name', default='gemini-1.5-flash')
        self.temperature = config.get('gemini', 'temperature', default=0.1)
        self.max_tokens = config.get('gemini', 'max_output_tokens', default=2048)
        self.timeout = config.get('gemini', 'timeout_seconds', default=30)
        
        # Initialize Gemini API
        self.client = genai.Client(api_key=self.api_key)
        
        logger.info(f"Gemini RCA Engine initialized with model: {self.model_name}")
    
    def analyze(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Perform root cause analysis with retry logic."""
        max_retries = self.config.get('retry_policy', 'max_retries', default=3)
        initial_backoff = self.config.get('retry_policy', 'initial_backoff_seconds', default=2)
        max_backoff = self.config.get('retry_policy', 'max_backoff_seconds', default=60)
        backoff_multiplier = self.config.get('retry_policy', 'backoff_multiplier', default=2)
        
        backoff = initial_backoff
        last_error = None
        
        for attempt in range(1, max_retries + 1):
            try:
                logger.info(f"Attempting RCA analysis (attempt {attempt}/{max_retries})")
                result = self._perform_analysis(context)
                logger.info("RCA analysis completed successfully")
                return result
                
            except Exception as e:
                last_error = e
                logger.warning(f"RCA analysis attempt {attempt} failed: {e}")
                
                if attempt < max_retries:
                    sleep_time = min(backoff, max_backoff)
                    logger.info(f"Retrying in {sleep_time} seconds...")
                    time.sleep(sleep_time)
                    backoff *= backoff_multiplier
        
        # All retries exhausted
        logger.error(f"RCA analysis failed after {max_retries} attempts: {last_error}")
        return self._create_fallback_response(context, str(last_error))
    
    def _perform_analysis(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute the actual RCA analysis."""
        prompt = self._construct_prompt(context)
        
        # Call Gemini API with new client
        logger.debug(f"Calling Gemini with model: {self.model_name}")
        response = self.client.models.generate_content(
            model=self.model_name,
            contents=prompt,
            config={
                "temperature": self.temperature,
                "max_output_tokens": self.max_tokens,
            }
        )
        
        # Extract and parse JSON response
        response_text = response.text.strip()
        logger.debug(f"Gemini response: {response_text[:200]}...")
        
        # Try to extract JSON from response
        rca_result = self._parse_json_response(response_text)
        
        # Validate and sanitize
        validated_result = self._validate_and_sanitize(rca_result)
        
        return validated_result
    
    def _construct_prompt(self, context: Dict[str, Any]) -> str:
        """Construct a structured prompt for Gemini."""
        anomaly = context.get('anomaly', {})
        features = context.get('features', {})
        logs = context.get('logs', {})
        history = context.get('anomaly_history', {})
        network = context.get('network', {})

        net_section = ""
        if network and not network.get('error'):
            net_section = f"""
NETWORK SECURITY CONTEXT (Last {network.get('time_window_minutes', 10)} minutes):
- Total Connections Observed: {network.get('total_connections', 0)}
- Failed Connections: {network.get('failed_connections', 0)} (ratio: {network.get('failed_connection_ratio', 0.0)})
- Unique Ports Contacted: {network.get('unique_ports_contacted', 0)}
- Top Source IP: {network.get('top_source_ip', 'N/A')}
- Sensitive Services Touched: {', '.join(network.get('sensitive_services_touched', [])) or 'None'}
- Port Scan Pattern Detected: {network.get('scan_pattern_detected', False)}
- Ports Sample: {network.get('top_ports_sample', [])}
"""

        prompt = f"""You are a senior Site Reliability Engineer performing root cause analysis for an AIOps platform.

ANOMALY DETECTED:
Machine ID: {anomaly.get('machine_id', 'unknown')}
Timestamp: {anomaly.get('timestamp', 'unknown')}
Anomaly Type: {anomaly.get('anomaly_type', 'unknown')}
Anomaly Score: {anomaly.get('anomaly_score', 'unknown')}
Affected Metrics: {anomaly.get('affected_metrics', [])}

RECENT FEATURE TRENDS (Last {features.get('time_window_minutes', 30)} minutes):
- Total Samples: {features.get('total_samples', 0)}
- CPU Usage: {self._format_stats(features.get('cpu', {}))}
- Memory Usage: {self._format_stats(features.get('memory', {}))}
- Network Activity: {self._format_stats(features.get('network', {}))}

LOG INTELLIGENCE (Last {logs.get('time_window_minutes', 10)} minutes):
- Failed Login Attempts: {logs.get('failed_login_attempts', 0)}
- Error Logs: {logs.get('error_count', 0)}
- Warning Logs: {logs.get('warning_count', 0)}
- Critical Logs: {logs.get('critical_count', 0)}
- Total Relevant Logs: {logs.get('total_relevant_logs', 0)}
{net_section}
ANOMALY HISTORY:
{self._format_history(history)}

TASK: Perform expert-level root cause analysis. Consider whether this could be a port scan, brute-force attempt, lateral movement, or suspicious probing based on the network security context. Provide ONLY a valid JSON response with no additional text.

REQUIRED OUTPUT SCHEMA:
{{
  "probable_root_cause": "string - concise description of the most likely root cause",
  "affected_components": ["array of strings - choose from: cpu, memory, network, application, security, disk"],
  "severity": integer between 1-10 (1=minor, 10=critical),
  "confidence": float between 0.0-1.0 (0=low confidence, 1=high confidence),
  "immediate_actions": ["array of strings - specific actionable steps to resolve or mitigate"],
  "escalate_to_human": boolean - true if human intervention is required
}}

IMPORTANT: Return ONLY the JSON object, no markdown formatting, no explanations, no additional text."""

        return prompt
    
    def _format_stats(self, stats: Dict) -> str:
        """Format statistics for the prompt."""
        if not stats or stats.get('count', 0) == 0:
            return "No data available"
        
        return f"Min: {stats.get('min', 'N/A')}, Max: {stats.get('max', 'N/A')}, Avg: {stats.get('avg', 'N/A')}, Latest: {stats.get('latest', 'N/A')}"
    
    def _format_history(self, history: Dict) -> str:
        """Format anomaly history for the prompt."""
        if not history:
            return "No history available"
        
        lines = []
        for key, value in history.items():
            if key != 'error':
                lines.append(f"- Anomalies in {key}: {value}")
        
        return '\n'.join(lines) if lines else "No history available"
    
    def _parse_json_response(self, response_text: str) -> Dict:
        """Parse JSON from Gemini response, handling various formats."""
        # Remove markdown code blocks if present
        text = response_text.strip()
        if text.startswith('```json'):
            text = text[7:]
        elif text.startswith('```'):
            text = text[3:]
        if text.endswith('```'):
            text = text[:-3]
        text = text.strip()
        
        try:
            return json.loads(text)
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse JSON response: {e}")
            logger.debug(f"Raw response: {text}")
            raise ValueError(f"Invalid JSON in Gemini response: {e}")
    
    def _validate_and_sanitize(self, rca_result: Dict) -> Dict:
        """Validate and sanitize the RCA result."""
        allowed_components = self.config.get('validation', 'allowed_components', 
                                            default=['cpu', 'memory', 'network', 'application', 'security', 'disk'])
        severity_range = self.config.get('validation', 'severity_range', default=[1, 10])
        confidence_range = self.config.get('validation', 'confidence_range', default=[0.0, 1.0])
        
        # Create validated response with defaults
        validated = {
            'probable_root_cause': str(rca_result.get('probable_root_cause', 'Unable to determine root cause')),
            'affected_components': [],
            'severity': 5,
            'confidence': 0.5,
            'immediate_actions': [],
            'escalate_to_human': True
        }
        
        # Validate affected_components
        components = rca_result.get('affected_components', [])
        if isinstance(components, list):
            validated['affected_components'] = [
                comp for comp in components if comp in allowed_components
            ]
        
        # Validate severity
        try:
            severity = int(rca_result.get('severity', 5))
            validated['severity'] = max(severity_range[0], min(severity, severity_range[1]))
        except (ValueError, TypeError):
            pass
        
        # Validate confidence
        try:
            confidence = float(rca_result.get('confidence', 0.5))
            validated['confidence'] = max(confidence_range[0], min(confidence, confidence_range[1]))
        except (ValueError, TypeError):
            pass
        
        # Validate immediate_actions
        actions = rca_result.get('immediate_actions', [])
        if isinstance(actions, list):
            validated['immediate_actions'] = [str(action) for action in actions if action]
        
        # Validate escalate_to_human
        validated['escalate_to_human'] = bool(rca_result.get('escalate_to_human', True))
        
        return validated
    
    def _create_fallback_response(self, context: Dict, error_message: str) -> Dict:
        """Create a fallback response when analysis fails."""
        return {
            'probable_root_cause': f'Analysis failed: {error_message}',
            'affected_components': ['application'],
            'severity': 7,
            'confidence': 0.0,
            'immediate_actions': [
                'Review system logs manually',
                'Check service health status',
                'Contact on-call engineer'
            ],
            'escalate_to_human': True,
            'error': error_message
        }


class RCAService:
    """Main RCA service that orchestrates the entire pipeline."""
    
    def __init__(self, config_path: str = "config.json"):
        self.config = ConfigManager(config_path)
        
        # Initialize Redis connection
        self.redis = redis.Redis(
            host=self.config.get('redis', 'host'),
            port=self.config.get('redis', 'port'),
            db=self.config.get('redis', 'db', default=0),
            decode_responses=self.config.get('redis', 'decode_responses', default=True)
        )
        
        # Test Redis connection
        self.redis.ping()
        logger.info("Redis connection established")
        
        # Initialize components
        self.context_gatherer = ContextGatherer(self.redis, self.config)
        self.rca_engine = GeminiRCAEngine(self.config)
        
        # Stream and consumer group settings
        self.anomaly_stream = self.config.get('streams', 'anomalies')
        self.rca_output_stream = self.config.get('streams', 'rca_output')
        self.consumer_group = self.config.get('consumer_group', 'name')
        self.consumer_name = self.config.get('consumer_group', 'consumer_name')
        
        # Ensure consumer group exists
        self._ensure_consumer_group()
    
    def _ensure_consumer_group(self):
        """Create consumer group if it doesn't exist."""
        try:
            self.redis.xgroup_create(
                name=self.anomaly_stream,
                groupname=self.consumer_group,
                id='0',
                mkstream=True
            )
            logger.info(f"Consumer group '{self.consumer_group}' created")
        except redis.ResponseError as e:
            if 'BUSYGROUP' in str(e):
                logger.info(f"Consumer group '{self.consumer_group}' already exists")
            else:
                raise
    
    def process_anomaly(self, entry_id: str, anomaly_data: Dict) -> Dict:
        """Process a single anomaly event."""
        start_time = time.time()
        
        try:
            logger.info(f"Processing anomaly {entry_id} for machine {anomaly_data.get('machine_id')}")
            
            # Step 1: Gather context
            context = self.context_gatherer.gather_context(anomaly_data)
            
            # Step 2: Perform RCA analysis
            rca_result = self.rca_engine.analyze(context)
            
            # Step 3: Construct enriched output
            output = {
                # Original anomaly metadata
                'anomaly_id': entry_id,
                'machine_id': anomaly_data.get('machine_id'),
                'anomaly_timestamp': anomaly_data.get('timestamp'),
                'anomaly_type': anomaly_data.get('anomaly_type'),
                'anomaly_score': anomaly_data.get('anomaly_score'),
                
                # RCA results
                'rca': rca_result,
                
                # Processing metadata
                'processed_at': datetime.now().isoformat(),
                'processing_time_ms': int((time.time() - start_time) * 1000),
                'model': self.rca_engine.model_name,
                'service_version': '1.0.0'
            }
            
            # Step 4: Publish to RCA output stream
            self._publish_rca_result(output)
            
            logger.info(f"Anomaly {entry_id} processed successfully in {output['processing_time_ms']}ms")
            return output
            
        except Exception as e:
            logger.error(f"Error processing anomaly {entry_id}: {e}")
            logger.error(traceback.format_exc())
            raise
    
    def _publish_rca_result(self, result: Dict):
        """Publish RCA result to Redis stream."""
        try:
            # Flatten nested dict for Redis stream, ensuring no None values
            flattened = {
                'anomaly_id': str(result.get('anomaly_id', '')),
                'machine_id': str(result.get('machine_id', 'unknown')),
                'anomaly_timestamp': str(result.get('anomaly_timestamp', '')),
                'processed_at': str(result.get('processed_at', '')),
                'processing_time_ms': str(result.get('processing_time_ms', 0)),
                'model': str(result.get('model', 'unknown')),
                'probable_root_cause': str(result.get('rca', {}).get('probable_root_cause', '')),
                'affected_components': json.dumps(result.get('rca', {}).get('affected_components', [])),
                'severity': str(result.get('rca', {}).get('severity', 0)),
                'confidence': str(result.get('rca', {}).get('confidence', 0.0)),
                'immediate_actions': json.dumps(result.get('rca', {}).get('immediate_actions', [])),
                'escalate_to_human': str(result.get('rca', {}).get('escalate_to_human', True)),
                'full_result': json.dumps(result)
            }
            
            entry_id = self.redis.xadd(self.rca_output_stream, flattened)
            logger.info(f"RCA result published to {self.rca_output_stream}: {entry_id}")
            
        except Exception as e:
            logger.error(f"Failed to publish RCA result: {e}")
            raise
    
    def run(self):
        """Main processing loop - runs continuously."""
        logger.info("="*80)
        logger.info("RCA Service Starting")
        logger.info(f"Consuming from: {self.anomaly_stream}")
        logger.info(f"Publishing to: {self.rca_output_stream}")
        logger.info(f"Consumer Group: {self.consumer_group}")
        logger.info(f"Consumer Name: {self.consumer_name}")
        logger.info("="*80)
        
        block_ms = self.config.get('processing', 'block_ms', default=5000)
        batch_size = self.config.get('processing', 'batch_size', default=1)
        last_id = '>'
        
        while True:
            try:
                # Read from stream using consumer group
                messages = self.redis.xreadgroup(
                    groupname=self.consumer_group,
                    consumername=self.consumer_name,
                    streams={self.anomaly_stream: last_id},
                    count=batch_size,
                    block=block_ms
                )
                
                if not messages:
                    continue
                
                # Process each message
                for stream_name, entries in messages:
                    for entry_id, data in entries:
                        try:
                            # Process the anomaly
                            self.process_anomaly(entry_id, data)
                            
                            # Acknowledge successful processing
                            self.redis.xack(self.anomaly_stream, self.consumer_group, entry_id)
                            logger.debug(f"Message {entry_id} acknowledged")
                            
                        except Exception as e:
                            logger.error(f"Failed to process message {entry_id}: {e}")
                            # Don't acknowledge - message will be retried
                
            except KeyboardInterrupt:
                logger.info("Shutdown signal received")
                break
            except Exception as e:
                logger.error(f"Error in main loop: {e}")
                logger.error(traceback.format_exc())
                time.sleep(5)  # Brief pause before retrying
        
        logger.info("RCA Service stopped")


def main():
    """Entry point for the RCA service."""
    try:
        service = RCAService(config_path="config.json")
        service.run()
    except Exception as e:
        logger.critical(f"Failed to start RCA service: {e}")
        logger.critical(traceback.format_exc())
        sys.exit(1)


if __name__ == '__main__':
    main()
