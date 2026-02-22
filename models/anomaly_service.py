"""
AIOps Anomaly Detection Service

A real-time anomaly detection service using Isolation Forest that:
- Consumes enriched feature vectors from Redis streams
- Maintains independent models per machine
- Implements cold-start warm-up with configurable buffer size
- Performs real-time scoring with anomaly detection
- Supports continuous adaptation via periodic retraining
- Publishes anomaly events with explainability
- Provides fault-tolerant stream processing

Architecture:
- Redis consumer groups for reliable message consumption
- Per-machine Isolation Forest models (scikit-learn)
- Sliding window for continuous learning
- Model persistence using joblib
- Graceful shutdown and error handling
"""

import json
import logging
import signal
import sys
import time
import os
from collections import deque, defaultdict
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass, field, asdict
from pathlib import Path
from threading import Lock

import numpy as np
import redis
import joblib
from sklearn.ensemble import IsolationForest


# ============================================================================
# Configuration Management
# ============================================================================

class ServiceConfig:
    """Manages anomaly detection service configuration."""
    
    def __init__(self, config_path: str = "config.json"):
        """Load configuration from JSON file."""
        with open(config_path, 'r') as f:
            self.config = json.load(f)
    
    def get(self, key: str, default=None):
        """Get configuration value."""
        return self.config.get(key, default)
    
    @property
    def redis_host(self) -> str:
        return self.config.get('redis_host', 'localhost')
    
    @property
    def redis_port(self) -> int:
        return self.config.get('redis_port', 6379)
    
    @property
    def redis_db(self) -> int:
        return self.config.get('redis_db', 0)
    
    @property
    def redis_password(self) -> str:
        return self.config.get('redis_password', '')
    
    @property
    def features_stream(self) -> str:
        return self.config.get('features_stream', 'aiops:features')
    
    @property
    def anomalies_stream(self) -> str:
        return self.config.get('anomalies_stream', 'aiops:anomalies')
    
    @property
    def consumer_group(self) -> str:
        return self.config.get('consumer_group', 'anomaly-detection')
    
    @property
    def consumer_name(self) -> str:
        return self.config.get('consumer_name', 'anomaly-worker-01')
    
    @property
    def batch_size(self) -> int:
        return self.config.get('batch_size', 10)
    
    @property
    def coldstart_buffer_size(self) -> int:
        """Number of samples to buffer before initial training."""
        return self.config.get('coldstart_buffer_size', 100)
    
    @property
    def contamination(self) -> float:
        """Contamination parameter for Isolation Forest."""
        return self.config.get('contamination', 0.05)
    
    @property
    def anomaly_threshold(self) -> float:
        """Threshold for anomaly score (higher = more anomalous)."""
        return self.config.get('anomaly_threshold', 0.0)
    
    @property
    def n_estimators(self) -> int:
        """Number of trees in Isolation Forest."""
        return self.config.get('n_estimators', 100)
    
    @property
    def max_samples(self) -> int:
        """Maximum samples for training Isolation Forest."""
        return self.config.get('max_samples', 256)
    
    @property
    def sliding_window_size(self) -> int:
        """Size of sliding window for continuous learning (number of samples)."""
        return self.config.get('sliding_window_size', 1000)
    
    @property
    def retrain_interval_seconds(self) -> int:
        """How often to retrain models (seconds)."""
        return self.config.get('retrain_interval_seconds', 3600)
    
    @property
    def model_persistence_dir(self) -> str:
        """Directory to save trained models."""
        return self.config.get('model_persistence_dir', 'models_data')
    
    @property
    def top_k_features(self) -> int:
        """Number of top deviating features to include for explainability."""
        return self.config.get('top_k_features', 5)
    
    @property
    def log_level(self) -> str:
        return self.config.get('log_level', 'INFO')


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
            logging.FileHandler('anomaly_service.log', mode='a')
        ]
    )
    return logging.getLogger('aiops.anomaly')


# ============================================================================
# Data Models
# ============================================================================

@dataclass
class FeatureVector:
    """Enriched feature vector from upstream."""
    machine_id: str
    timestamp: float
    cpu_percent: float
    memory_percent: float
    disk_percent: float
    cpu_mean: float
    cpu_std: float
    memory_mean: float
    memory_std: float
    cpu_rate_of_change: float
    memory_rate_of_change: float
    network_send_rate: float
    network_recv_rate: float
    system_pressure: float
    failed_login_count: int
    error_log_count: int
    warning_log_count: int
    window_size: int
    # Security features (default 0 for backward compat with old streams)
    unique_ports_contacted: int = 0
    connection_attempt_rate: float = 0.0
    failed_connection_ratio: float = 0.0
    sequential_port_score: float = 0.0
    short_connection_ratio: float = 0.0
    sensitive_port_access_count: int = 0
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'FeatureVector':
        """Create FeatureVector from dictionary. Handles missing fields safely."""
        return cls(
            machine_id=data.get('machine_id', ''),
            timestamp=data.get('timestamp', time.time()),
            cpu_percent=data.get('cpu_percent', 0.0),
            memory_percent=data.get('memory_percent', 0.0),
            disk_percent=data.get('disk_percent', 0.0),
            cpu_mean=data.get('cpu_mean', 0.0),
            cpu_std=data.get('cpu_std', 0.0),
            memory_mean=data.get('memory_mean', 0.0),
            memory_std=data.get('memory_std', 0.0),
            cpu_rate_of_change=data.get('cpu_rate_of_change', 0.0),
            memory_rate_of_change=data.get('memory_rate_of_change', 0.0),
            network_send_rate=data.get('network_send_rate', 0.0),
            network_recv_rate=data.get('network_recv_rate', 0.0),
            system_pressure=data.get('system_pressure', 0.0),
            failed_login_count=data.get('failed_login_count', 0),
            error_log_count=data.get('error_log_count', 0),
            warning_log_count=data.get('warning_log_count', 0),
            window_size=data.get('window_size', 0),
            # Security features (zero-safe defaults for backward compat)
            unique_ports_contacted=int(data.get('unique_ports_contacted', 0)),
            connection_attempt_rate=float(data.get('connection_attempt_rate', 0.0)),
            failed_connection_ratio=float(data.get('failed_connection_ratio', 0.0)),
            sequential_port_score=float(data.get('sequential_port_score', 0.0)),
            short_connection_ratio=float(data.get('short_connection_ratio', 0.0)),
            sensitive_port_access_count=int(data.get('sensitive_port_access_count', 0)),
        )
    
    def to_feature_array(self) -> np.ndarray:
        """Convert to numpy array for model input (excluding metadata)."""
        return np.array([
            self.cpu_percent,
            self.memory_percent,
            self.disk_percent,
            self.cpu_mean,
            self.cpu_std,
            self.memory_mean,
            self.memory_std,
            self.cpu_rate_of_change,
            self.memory_rate_of_change,
            self.network_send_rate,
            self.network_recv_rate,
            self.system_pressure,
            float(self.failed_login_count),
            float(self.error_log_count),
            float(self.warning_log_count)
        ])
    
    @staticmethod
    def get_feature_names() -> List[str]:
        """Get feature names for explainability."""
        return [
            'cpu_percent',
            'memory_percent',
            'disk_percent',
            'cpu_mean',
            'cpu_std',
            'memory_mean',
            'memory_std',
            'cpu_rate_of_change',
            'memory_rate_of_change',
            'network_send_rate',
            'network_recv_rate',
            'system_pressure',
            'failed_login_count',
            'error_log_count',
            'warning_log_count'
        ]


@dataclass
class AnomalyEvent:
    """Anomaly detection event."""
    machine_id: str
    timestamp: float
    anomaly_score: float
    is_anomaly: bool
    model_version: str
    top_deviating_features: Dict[str, float]
    feature_vector: Dict[str, Any]
    anomaly_type: str = "ml_detected"
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for Redis."""
        return {
            'machine_id': self.machine_id,
            'timestamp': self.timestamp,
            'anomaly_score': self.anomaly_score,
            'is_anomaly': self.is_anomaly,
            'anomaly_type': self.anomaly_type,
            'model_version': self.model_version,
            'top_deviating_features': self.top_deviating_features,
            'feature_vector': self.feature_vector
        }


# ============================================================================
# Rule-Based Fast Alert Detector
# ============================================================================

class RuleBasedAlertDetector:
    """
    Deterministic, zero-latency alert detector for known attack patterns.

    Runs BEFORE the Isolation Forest model so critical network events
    produce an anomaly event immediately, even during the cold-start phase.

    Thresholds (configurable via constructor kwargs):
      - port_scan_unique_ports   : unique ports in 30 s window → default 20
      - failed_ratio_threshold   : failed_connection_ratio       → default 0.9
      - sequential_score_threshold: sequential_port_score        → default 0.7
      - sensitive_port_threshold : sensitive_port_access_count   → default 1
        (only triggers if connection came from an external IP)
    """

    def __init__(
        self,
        logger: logging.Logger,
        port_scan_unique_ports: int = 20,
        failed_ratio_threshold: float = 0.9,
        sequential_score_threshold: float = 0.7,
        sensitive_port_threshold: int = 1,
    ):
        self.logger = logger
        self.port_scan_unique_ports = port_scan_unique_ports
        self.failed_ratio_threshold = failed_ratio_threshold
        self.sequential_score_threshold = sequential_score_threshold
        self.sensitive_port_threshold = sensitive_port_threshold

    def check(self, fv: 'FeatureVector') -> Optional[AnomalyEvent]:
        """
        Evaluate security rules against a feature vector.

        Returns an AnomalyEvent if any rule fires, else None.
        The caller should also run the ML model; rule events are ADDITIVE.
        """
        triggered_rule: Optional[str] = None
        score = 0.0

        # Rule 1 — Port scan: many unique ports contacted in the window
        if fv.unique_ports_contacted >= self.port_scan_unique_ports:
            triggered_rule = "port_scan_unique_ports"
            score = min(1.0, fv.unique_ports_contacted / self.port_scan_unique_ports)

        # Rule 2 — High failure ratio suggests brute-force / SYN scan
        elif fv.failed_connection_ratio >= self.failed_ratio_threshold:
            triggered_rule = "high_failed_connection_ratio"
            score = fv.failed_connection_ratio

        # Rule 3 — Sequential port enumeration
        elif fv.sequential_port_score >= self.sequential_score_threshold:
            triggered_rule = "sequential_port_scan"
            score = fv.sequential_port_score

        # Rule 4 — Access to sensitive port (Redis, DB, RDP, SSH …)
        elif fv.sensitive_port_access_count >= self.sensitive_port_threshold:
            triggered_rule = "sensitive_port_access"
            score = min(1.0, fv.sensitive_port_access_count / 5.0)

        if triggered_rule is None:
            return None

        self.logger.warning(
            f"[RULE-ALERT] {triggered_rule} | machine={fv.machine_id} | "
            f"score={score:.3f} | "
            f"unique_ports={fv.unique_ports_contacted} | "
            f"failed_ratio={fv.failed_connection_ratio:.2f} | "
            f"seq_score={fv.sequential_port_score:.2f} | "
            f"sensitive_count={fv.sensitive_port_access_count}"
        )

        return AnomalyEvent(
            machine_id=fv.machine_id,
            timestamp=fv.timestamp,
            anomaly_score=round(score, 4),
            is_anomaly=True,
            model_version="rule-based",
            anomaly_type="network_scan",
            top_deviating_features={
                "unique_ports_contacted": float(fv.unique_ports_contacted),
                "failed_connection_ratio": fv.failed_connection_ratio,
                "sequential_port_score": fv.sequential_port_score,
                "sensitive_port_access_count": float(fv.sensitive_port_access_count),
            },
            feature_vector={
                "triggered_rule": triggered_rule,
                "unique_ports_contacted": fv.unique_ports_contacted,
                "connection_attempt_rate": fv.connection_attempt_rate,
                "failed_connection_ratio": fv.failed_connection_ratio,
                "sequential_port_score": fv.sequential_port_score,
                "short_connection_ratio": fv.short_connection_ratio,
                "sensitive_port_access_count": fv.sensitive_port_access_count,
            },
        )


# ============================================================================
# Machine Model Manager
# ============================================================================

class MachineModel:
    """Manages Isolation Forest model for a single machine."""
    
    def __init__(
        self,
        machine_id: str,
        config: ServiceConfig,
        logger: logging.Logger
    ):
        """
        Initialize machine model.
        
        Args:
            machine_id: Machine identifier
            config: Service configuration
            logger: Logger instance
        """
        self.machine_id = machine_id
        self.config = config
        self.logger = logger
        
        # Model state
        self.model: Optional[IsolationForest] = None
        self.model_version = "cold-start"
        self.is_trained = False
        
        # Cold-start buffer
        self.coldstart_buffer: List[FeatureVector] = []
        self.is_coldstart = True
        
        # Sliding window for continuous learning
        self.sliding_window: deque = deque(maxlen=config.sliding_window_size)
        
        # Training metadata
        self.last_training_time: Optional[float] = None
        self.training_count = 0
        
        # Statistics
        self.total_samples = 0
        self.anomaly_count = 0
        
        # Thread safety
        self.lock = Lock()
        
        # Try to load existing model
        self._load_model()
    
    def add_feature_vector(self, feature_vec: FeatureVector) -> Optional[AnomalyEvent]:
        """
        Add feature vector and perform anomaly detection.
        
        Args:
            feature_vec: Feature vector to process
        
        Returns:
            AnomalyEvent if model is trained, None during cold-start
        """
        with self.lock:
            self.total_samples += 1
            
            # Add to sliding window
            self.sliding_window.append(feature_vec)
            
            # Handle cold-start phase
            if self.is_coldstart:
                self.coldstart_buffer.append(feature_vec)
                
                if len(self.coldstart_buffer) >= self.config.coldstart_buffer_size:
                    self.logger.info(
                        f"[{self.machine_id}] Cold-start buffer full "
                        f"({len(self.coldstart_buffer)} samples). Training initial model..."
                    )
                    self._train_model()
                    self.is_coldstart = False
                
                return None
            
            # Perform anomaly detection
            if self.is_trained:
                anomaly_event = self._score_sample(feature_vec)
                
                # Check if retraining is needed
                if self._should_retrain():
                    self.logger.info(f"[{self.machine_id}] Triggering periodic retraining...")
                    self._train_model()
                
                return anomaly_event
            
            return None
    
    def _score_sample(self, feature_vec: FeatureVector) -> AnomalyEvent:
        """
        Score a single sample and detect anomalies.
        
        Args:
            feature_vec: Feature vector to score
        
        Returns:
            AnomalyEvent with detection results
        """
        # Convert to feature array
        X = feature_vec.to_feature_array().reshape(1, -1)
        
        # Get anomaly score (lower = more anomalous)
        decision_score = self.model.decision_function(X)[0]
        
        # Invert sign so higher = more anomalous
        anomaly_score = -decision_score
        
        # Predict anomaly flag
        is_anomaly = anomaly_score > self.config.anomaly_threshold
        
        if is_anomaly:
            self.anomaly_count += 1
        
        # Get top deviating features
        top_features = self._get_top_deviating_features(feature_vec, X)
        
        # Create anomaly event
        event = AnomalyEvent(
            machine_id=self.machine_id,
            timestamp=feature_vec.timestamp,
            anomaly_score=float(anomaly_score),
            is_anomaly=bool(is_anomaly),
            model_version=self.model_version,
            top_deviating_features=top_features,
            feature_vector=self._create_feature_dict(feature_vec)
        )
        
        return event
    
    def _get_top_deviating_features(
        self,
        feature_vec: FeatureVector,
        X: np.ndarray
    ) -> Dict[str, float]:
        """
        Identify top deviating features for explainability.
        
        Args:
            feature_vec: Original feature vector
            X: Feature array
        
        Returns:
            Dictionary of top K deviating feature names and values
        """
        feature_names = FeatureVector.get_feature_names()
        
        # Calculate feature deviations from training mean
        if len(self.sliding_window) > 0:
            # Get recent training data
            recent_data = np.array([
                fv.to_feature_array() for fv in list(self.sliding_window)[-min(100, len(self.sliding_window)):]
            ])
            
            # Calculate mean and std
            feature_means = np.mean(recent_data, axis=0)
            feature_stds = np.std(recent_data, axis=0) + 1e-8  # Avoid division by zero
            
            # Calculate z-scores (normalized deviations)
            z_scores = np.abs((X[0] - feature_means) / feature_stds)
            
            # Get top K features by z-score
            top_indices = np.argsort(z_scores)[-self.config.top_k_features:][::-1]
            
            top_features = {
                feature_names[i]: float(X[0][i])
                for i in top_indices
            }
        else:
            # Fallback: just return top K features by magnitude
            top_indices = np.argsort(np.abs(X[0]))[-self.config.top_k_features:][::-1]
            top_features = {
                feature_names[i]: float(X[0][i])
                for i in top_indices
            }
        
        return top_features
    
    def _create_feature_dict(self, feature_vec: FeatureVector) -> Dict[str, Any]:
        """Create a compact feature dictionary for the event."""
        return {
            'cpu_percent': feature_vec.cpu_percent,
            'memory_percent': feature_vec.memory_percent,
            'system_pressure': feature_vec.system_pressure,
            'error_log_count': feature_vec.error_log_count,
            'warning_log_count': feature_vec.warning_log_count
        }
    
    def _train_model(self):
        """Train or retrain the Isolation Forest model."""
        try:
            # Get training data
            if self.is_coldstart:
                training_data = self.coldstart_buffer
            else:
                training_data = list(self.sliding_window)
            
            if len(training_data) < 10:
                self.logger.warning(
                    f"[{self.machine_id}] Insufficient training data ({len(training_data)} samples)"
                )
                return
            
            # Convert to numpy array
            X_train = np.array([fv.to_feature_array() for fv in training_data])
            
            # Train Isolation Forest
            self.model = IsolationForest(
                contamination=self.config.contamination,
                n_estimators=self.config.n_estimators,
                max_samples=min(self.config.max_samples, len(training_data)),
                random_state=42,
                n_jobs=-1  # Use all CPU cores
            )
            
            self.model.fit(X_train)
            
            # Update metadata
            self.training_count += 1
            self.last_training_time = time.time()
            self.model_version = f"v{self.training_count}_{int(self.last_training_time)}"
            self.is_trained = True
            
            self.logger.info(
                f"[{self.machine_id}] Model trained successfully | "
                f"version={self.model_version} | "
                f"samples={len(training_data)} | "
                f"contamination={self.config.contamination}"
            )
            
            # Persist model to disk
            self._save_model()
            
        except Exception as e:
            self.logger.error(f"[{self.machine_id}] Error training model: {e}", exc_info=True)
    
    def _should_retrain(self) -> bool:
        """Check if model should be retrained."""
        if not self.last_training_time:
            return False
        
        time_since_training = time.time() - self.last_training_time
        return time_since_training >= self.config.retrain_interval_seconds
    
    def _save_model(self):
        """Persist model to disk using joblib."""
        try:
            # Create models directory if it doesn't exist
            models_dir = Path(self.config.model_persistence_dir)
            models_dir.mkdir(parents=True, exist_ok=True)
            
            # Save model
            model_path = models_dir / f"{self.machine_id}_model.joblib"
            
            model_data = {
                'model': self.model,
                'model_version': self.model_version,
                'training_count': self.training_count,
                'last_training_time': self.last_training_time,
                'total_samples': self.total_samples,
                'anomaly_count': self.anomaly_count
            }
            
            joblib.dump(model_data, model_path)
            
            self.logger.debug(f"[{self.machine_id}] Model saved to {model_path}")
            
        except Exception as e:
            self.logger.error(f"[{self.machine_id}] Error saving model: {e}")
    
    def _load_model(self):
        """Load existing model from disk."""
        try:
            models_dir = Path(self.config.model_persistence_dir)
            model_path = models_dir / f"{self.machine_id}_model.joblib"
            
            if model_path.exists():
                model_data = joblib.load(model_path)
                
                self.model = model_data['model']
                self.model_version = model_data['model_version']
                self.training_count = model_data['training_count']
                self.last_training_time = model_data['last_training_time']
                self.total_samples = model_data.get('total_samples', 0)
                self.anomaly_count = model_data.get('anomaly_count', 0)
                self.is_trained = True
                self.is_coldstart = False
                
                self.logger.info(
                    f"[{self.machine_id}] Loaded existing model | "
                    f"version={self.model_version} | "
                    f"training_count={self.training_count}"
                )
        except Exception as e:
            self.logger.debug(f"[{self.machine_id}] No existing model found or error loading: {e}")
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get model statistics."""
        with self.lock:
            return {
                'machine_id': self.machine_id,
                'is_trained': self.is_trained,
                'is_coldstart': self.is_coldstart,
                'model_version': self.model_version,
                'total_samples': self.total_samples,
                'anomaly_count': self.anomaly_count,
                'coldstart_buffer_size': len(self.coldstart_buffer),
                'sliding_window_size': len(self.sliding_window),
                'training_count': self.training_count,
                'last_training_time': self.last_training_time
            }


# ============================================================================
# Anomaly Detection Service
# ============================================================================

class AnomalyDetectionService:
    """Main anomaly detection service."""
    
    def __init__(self, config_path: str = "config.json"):
        """Initialize the service."""
        self.config = ServiceConfig(config_path)
        self.logger = setup_logging(self.config.log_level)
        
        # Redis connection
        self.redis_client = self._connect_redis()
        
        # Machine models (one per machine_id)
        self.machine_models: Dict[str, MachineModel] = {}

        # Rule-based fast alert detector
        self.rule_detector = RuleBasedAlertDetector(self.logger)

        # Service state
        self.running = False
        
        # Statistics
        self.stats = {
            'features_processed': 0,
            'anomalies_detected': 0,
            'anomalies_published': 0,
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
            self.logger.info(f"[OK] Connected to Redis at {self.config.redis_host}:{self.config.redis_port}")
            return client
        except redis.ConnectionError as e:
            self.logger.error(f"✗ Failed to connect to Redis: {e}")
            raise
    
    def _ensure_consumer_group(self):
        """Ensure consumer group exists for features stream."""
        try:
            self.redis_client.xgroup_create(
                self.config.features_stream,
                self.config.consumer_group,
                id='0',
                mkstream=True
            )
            self.logger.info(
                f"Created consumer group '{self.config.consumer_group}' "
                f"for {self.config.features_stream}"
            )
        except redis.ResponseError as e:
            if 'BUSYGROUP' in str(e):
                self.logger.info(f"Consumer group already exists for {self.config.features_stream}")
            else:
                self.logger.warning(f"Error creating consumer group: {e}")
    
    def start(self):
        """Start the anomaly detection service."""
        self.running = True
        self.logger.info("="*70)
        self.logger.info("AIOps Anomaly Detection Service Started")
        self.logger.info("="*70)
        
        # Ensure consumer group exists
        self._ensure_consumer_group()
        
        self.logger.info(f"Configuration:")
        self.logger.info(f"  Consuming from: {self.config.features_stream}")
        self.logger.info(f"  Publishing to: {self.config.anomalies_stream}")
        self.logger.info(f"  Cold-start buffer: {self.config.coldstart_buffer_size} samples")
        self.logger.info(f"  Contamination: {self.config.contamination}")
        self.logger.info(f"  Retrain interval: {self.config.retrain_interval_seconds}s")
        self.logger.info(f"  Model persistence: {self.config.model_persistence_dir}")
        self.logger.info("="*70)
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        # Start processing loop
        self._processing_loop()
    
    def stop(self):
        """Stop the service gracefully."""
        self.logger.info("Stopping Anomaly Detection Service...")
        self.running = False
        
        # Save all models one last time
        self._save_all_models()
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.stop()
        sys.exit(0)
    
    def _processing_loop(self):
        """Main processing loop."""
        last_stats_time = time.time()
        
        while self.running:
            try:
                # Process features from stream
                processed_count = self._process_features_stream()
                
                # Log statistics every 60 seconds
                current_time = time.time()
                if current_time - last_stats_time >= 60:
                    self._log_statistics()
                    last_stats_time = current_time
                
                # Small sleep if no data processed
                if processed_count == 0:
                    time.sleep(0.1)
                    
            except Exception as e:
                self.logger.error(f"Error in processing loop: {e}", exc_info=True)
                time.sleep(1)
    
    def _process_features_stream(self) -> int:
        """
        Process feature vectors from Redis stream.
        
        Returns:
            Number of messages processed
        """
        try:
            # Read from stream using consumer group
            messages = self.redis_client.xreadgroup(
                self.config.consumer_group,
                self.config.consumer_name,
                {self.config.features_stream: '>'},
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
                        
                        # Create feature vector
                        feature_vec = FeatureVector.from_dict(payload)
                        
                        machine_id = feature_vec.machine_id
                        if not machine_id:
                            self.logger.warning(f"Feature vector missing machine_id: {message_id}")
                            self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                            continue
                        
                        # Get or create machine model
                        if machine_id not in self.machine_models:
                            self.machine_models[machine_id] = MachineModel(
                                machine_id,
                                self.config,
                                self.logger
                            )
                            self.stats['machines_tracked'] = len(self.machine_models)
                            self.logger.info(f"Created new model for machine: {machine_id}")
                        
                        model = self.machine_models[machine_id]
                        
                        # --- Rule-based fast alerts (before ML, fires even in cold-start) ---
                        rule_event = self.rule_detector.check(feature_vec)
                        if rule_event:
                            self.stats['anomalies_detected'] += 1
                            self._publish_anomaly_event(rule_event)

                        # Add feature vector and get ML anomaly event
                        anomaly_event = model.add_feature_vector(feature_vec)
                        
                        # Publish anomaly event if model is trained
                        if anomaly_event:
                            if anomaly_event.is_anomaly:
                                self.stats['anomalies_detected'] += 1
                                self.logger.warning(
                                f"[!] ANOMALY DETECTED | "
                                )
                            
                            self._publish_anomaly_event(anomaly_event)
                        
                        # Acknowledge message
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
                        
                        processed_count += 1
                        self.stats['features_processed'] += 1
                        
                    except Exception as e:
                        self.logger.error(
                            f"Error processing feature message {message_id}: {e}",
                            exc_info=True
                        )
                        # Still acknowledge to prevent reprocessing
                        self.redis_client.xack(stream_name, self.config.consumer_group, message_id)
            
            return processed_count
            
        except Exception as e:
            self.logger.error(f"Error reading features stream: {e}")
            return 0
    
    def _publish_anomaly_event(self, event: AnomalyEvent):
        """
        Publish anomaly event to Redis stream.
        
        Args:
            event: Anomaly event to publish
        """
        try:
            # Convert to dict and then JSON
            event_dict = event.to_dict()
            payload = {'payload': json.dumps(event_dict)}
            
            # Add to anomalies stream
            stream_id = self.redis_client.xadd(
                self.config.anomalies_stream,
                payload,
                maxlen=10000,
                approximate=True
            )
            
            self.stats['anomalies_published'] += 1
            
            self.logger.debug(
                f"Published anomaly event for {event.machine_id} | "
                f"score={event.anomaly_score:.4f} | "
                f"is_anomaly={event.is_anomaly}"
            )
            
        except Exception as e:
            self.logger.error(f"Error publishing anomaly event: {e}")
    
    def _save_all_models(self):
        """Save all machine models to disk."""
        self.logger.info(f"Saving {len(self.machine_models)} machine models...")
        for machine_id, model in self.machine_models.items():
            try:
                model._save_model()
            except Exception as e:
                self.logger.error(f"Error saving model for {machine_id}: {e}")
    
    def _log_statistics(self):
        """Log service statistics."""
        self.logger.info(
            f"[STATS] Statistics | "
            f"Features: {self.stats['features_processed']} | "
            f"Anomalies: {self.stats['anomalies_detected']} | "
            f"Published: {self.stats['anomalies_published']} | "
            f"Machines: {self.stats['machines_tracked']}"
        )
        
        # Log per-machine statistics
        for machine_id, model in self.machine_models.items():
            stats = model.get_statistics()
            status = "[TRAINED]" if stats['is_trained'] else "[COLD-START]"
            self.logger.info(
                f"  [{machine_id}] {status} | "
                f"samples={stats['total_samples']} | "
                f"anomalies={stats['anomaly_count']} | "
                f"version={stats['model_version']}"
            )


# ============================================================================
# Main Entry Point
# ============================================================================

def main():
    """Main entry point."""
    print("="*80)
    print("AIOps Anomaly Detection Service")
    print("Real-time Isolation Forest-based Anomaly Detection")
    print("="*80)
    
    try:
        service = AnomalyDetectionService(config_path="config.json")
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
