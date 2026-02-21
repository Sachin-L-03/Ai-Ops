"""
Test Suite for Anomaly Detection Service

Run unit tests for the anomaly detection components.
"""

import unittest
import tempfile
import shutil
import json
import time
from pathlib import Path

import numpy as np
from anomaly_service import (
    FeatureVector,
    MachineModel,
    ServiceConfig
)


class TestFeatureVector(unittest.TestCase):
    """Test FeatureVector data model."""
    
    def test_from_dict(self):
        """Test creating FeatureVector from dictionary."""
        data = {
            'machine_id': 'test-machine',
            'timestamp': 1234567890.0,
            'cpu_percent': 45.5,
            'memory_percent': 60.2,
            'disk_percent': 70.0,
            'cpu_mean': 43.0,
            'cpu_std': 5.2,
            'memory_mean': 58.0,
            'memory_std': 8.1,
            'cpu_rate_of_change': 2.1,
            'memory_rate_of_change': 0.8,
            'network_send_rate': 1024000,
            'network_recv_rate': 2048000,
            'system_pressure': 27.3,
            'failed_login_count': 0,
            'error_log_count': 2,
            'warning_log_count': 5,
            'window_size': 150
        }
        
        fv = FeatureVector.from_dict(data)
        
        self.assertEqual(fv.machine_id, 'test-machine')
        self.assertEqual(fv.cpu_percent, 45.5)
        self.assertEqual(fv.memory_percent, 60.2)
    
    def test_to_feature_array(self):
        """Test converting to numpy array."""
        fv = FeatureVector(
            machine_id='test',
            timestamp=time.time(),
            cpu_percent=50.0,
            memory_percent=60.0,
            disk_percent=70.0,
            cpu_mean=48.0,
            cpu_std=5.0,
            memory_mean=58.0,
            memory_std=8.0,
            cpu_rate_of_change=1.0,
            memory_rate_of_change=0.5,
            network_send_rate=1000000,
            network_recv_rate=2000000,
            system_pressure=30.0,
            failed_login_count=0,
            error_log_count=2,
            warning_log_count=3,
            window_size=100
        )
        
        arr = fv.to_feature_array()
        
        self.assertIsInstance(arr, np.ndarray)
        self.assertEqual(len(arr), 15)  # 15 features
        self.assertEqual(arr[0], 50.0)  # cpu_percent
        self.assertEqual(arr[1], 60.0)  # memory_percent
    
    def test_get_feature_names(self):
        """Test getting feature names."""
        names = FeatureVector.get_feature_names()
        
        self.assertIsInstance(names, list)
        self.assertEqual(len(names), 15)
        self.assertIn('cpu_percent', names)
        self.assertIn('memory_percent', names)
        self.assertIn('system_pressure', names)


class TestMachineModel(unittest.TestCase):
    """Test MachineModel class."""
    
    def setUp(self):
        """Set up test fixtures."""
        # Create temporary directory for models
        self.temp_dir = tempfile.mkdtemp()
        
        # Create test config
        config_data = {
            'redis_host': 'localhost',
            'redis_port': 6379,
            'coldstart_buffer_size': 10,  # Small for testing
            'contamination': 0.1,
            'n_estimators': 10,
            'max_samples': 8,
            'sliding_window_size': 50,
            'retrain_interval_seconds': 3600,
            'model_persistence_dir': self.temp_dir,
            'top_k_features': 3,
            'anomaly_threshold': 0.0
        }
        
        # Save config to temp file
        self.config_path = Path(self.temp_dir) / "test_config.json"
        with open(self.config_path, 'w') as f:
            json.dump(config_data, f)
        
        self.config = ServiceConfig(str(self.config_path))
    
    def tearDown(self):
        """Clean up test fixtures."""
        shutil.rmtree(self.temp_dir)
    
    def create_feature_vector(self, **kwargs):
        """Helper to create test feature vector."""
        defaults = {
            'machine_id': 'test-machine',
            'timestamp': time.time(),
            'cpu_percent': 50.0,
            'memory_percent': 60.0,
            'disk_percent': 70.0,
            'cpu_mean': 48.0,
            'cpu_std': 5.0,
            'memory_mean': 58.0,
            'memory_std': 8.0,
            'cpu_rate_of_change': 1.0,
            'memory_rate_of_change': 0.5,
            'network_send_rate': 1000000,
            'network_recv_rate': 2000000,
            'system_pressure': 30.0,
            'failed_login_count': 0,
            'error_log_count': 2,
            'warning_log_count': 3,
            'window_size': 100
        }
        defaults.update(kwargs)
        return FeatureVector(**defaults)
    
    def test_coldstart_phase(self):
        """Test cold-start buffer phase."""
        import logging
        logger = logging.getLogger('test')
        
        model = MachineModel('test-machine', self.config, logger)
        
        self.assertTrue(model.is_coldstart)
        self.assertFalse(model.is_trained)
        
        # Add samples (less than buffer size)
        for i in range(5):
            fv = self.create_feature_vector()
            result = model.add_feature_vector(fv)
            self.assertIsNone(result)  # No results during cold-start
        
        self.assertTrue(model.is_coldstart)
        self.assertEqual(len(model.coldstart_buffer), 5)
    
    def test_training_after_coldstart(self):
        """Test model trains after cold-start buffer fills."""
        import logging
        logger = logging.getLogger('test')
        
        model = MachineModel('test-machine', self.config, logger)
        
        # Fill cold-start buffer
        for i in range(self.config.coldstart_buffer_size):
            fv = self.create_feature_vector(
                cpu_percent=40.0 + i,
                memory_percent=50.0 + i
            )
            model.add_feature_vector(fv)
        
        # Model should be trained now
        self.assertFalse(model.is_coldstart)
        self.assertTrue(model.is_trained)
        self.assertIsNotNone(model.model)
    
    def test_anomaly_detection(self):
        """Test anomaly detection after training."""
        import logging
        logger = logging.getLogger('test')
        
        model = MachineModel('test-machine', self.config, logger)
        
        # Train with normal samples
        for i in range(self.config.coldstart_buffer_size):
            fv = self.create_feature_vector(
                cpu_percent=np.random.uniform(40, 50),
                memory_percent=np.random.uniform(50, 60)
            )
            model.add_feature_vector(fv)
        
        # Add normal sample - should not be anomaly
        normal_fv = self.create_feature_vector(
            cpu_percent=45.0,
            memory_percent=55.0
        )
        result = model.add_feature_vector(normal_fv)
        
        self.assertIsNotNone(result)
        self.assertEqual(result.machine_id, 'test-machine')
        
        # Add anomalous sample - should be anomaly
        anomalous_fv = self.create_feature_vector(
            cpu_percent=99.0,
            memory_percent=98.0,
            system_pressure=97.0,
            error_log_count=50
        )
        result = model.add_feature_vector(anomalous_fv)
        
        self.assertIsNotNone(result)
        self.assertTrue(result.anomaly_score > 0)  # Should have positive score
    
    def test_model_persistence(self):
        """Test saving and loading models."""
        import logging
        logger = logging.getLogger('test')
        
        # Train a model
        model1 = MachineModel('test-machine', self.config, logger)
        
        for i in range(self.config.coldstart_buffer_size):
            fv = self.create_feature_vector()
            model1.add_feature_vector(fv)
        
        version1 = model1.model_version
        
        # Create new model instance (should load saved model)
        model2 = MachineModel('test-machine', self.config, logger)
        
        self.assertTrue(model2.is_trained)
        self.assertEqual(model2.model_version, version1)


def run_tests():
    """Run all tests."""
    unittest.main(argv=[''], exit=False, verbosity=2)


if __name__ == '__main__':
    run_tests()
