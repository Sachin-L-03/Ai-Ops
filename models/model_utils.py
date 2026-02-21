"""
Model Management Utilities

Utilities for managing, inspecting, and testing Isolation Forest models.
"""

import json
import sys
import time
from pathlib import Path
from typing import Dict, Any, List

import joblib
import redis
import numpy as np


def list_models(models_dir: str = "models_data") -> List[Dict[str, Any]]:
    """
    List all saved models.
    
    Args:
        models_dir: Directory containing saved models
    
    Returns:
        List of model information dictionaries
    """
    models_path = Path(models_dir)
    
    if not models_path.exists():
        print(f"❌ Models directory not found: {models_dir}")
        return []
    
    model_files = list(models_path.glob("*_model.joblib"))
    
    if not model_files:
        print(f"📭 No models found in {models_dir}")
        return []
    
    models_info = []
    
    print(f"\n📦 Found {len(model_files)} model(s):\n")
    print("=" * 80)
    
    for model_file in sorted(model_files):
        try:
            model_data = joblib.load(model_file)
            
            machine_id = model_file.stem.replace("_model", "")
            
            info = {
                'machine_id': machine_id,
                'model_version': model_data.get('model_version', 'unknown'),
                'training_count': model_data.get('training_count', 0),
                'last_training_time': model_data.get('last_training_time', 0),
                'total_samples': model_data.get('total_samples', 0),
                'anomaly_count': model_data.get('anomaly_count', 0),
                'file_path': str(model_file)
            }
            
            models_info.append(info)
            
            # Format last training time
            if info['last_training_time']:
                from datetime import datetime
                last_trained = datetime.fromtimestamp(info['last_training_time'])
                last_trained_str = last_trained.strftime('%Y-%m-%d %H:%M:%S')
            else:
                last_trained_str = "Never"
            
            # Calculate anomaly rate
            anomaly_rate = 0.0
            if info['total_samples'] > 0:
                anomaly_rate = (info['anomaly_count'] / info['total_samples']) * 100
            
            print(f"Machine ID: {info['machine_id']}")
            print(f"  Version: {info['model_version']}")
            print(f"  Training Count: {info['training_count']}")
            print(f"  Last Trained: {last_trained_str}")
            print(f"  Total Samples: {info['total_samples']}")
            print(f"  Anomalies: {info['anomaly_count']} ({anomaly_rate:.2f}%)")
            print(f"  File: {model_file.name}")
            print("-" * 80)
            
        except Exception as e:
            print(f"❌ Error loading {model_file}: {e}")
    
    return models_info


def inspect_model(machine_id: str, models_dir: str = "models_data"):
    """
    Inspect a specific model in detail.
    
    Args:
        machine_id: Machine identifier
        models_dir: Directory containing saved models
    """
    model_path = Path(models_dir) / f"{machine_id}_model.joblib"
    
    if not model_path.exists():
        print(f"❌ Model not found for machine: {machine_id}")
        print(f"   Expected path: {model_path}")
        return
    
    try:
        model_data = joblib.load(model_path)
        model = model_data['model']
        
        print(f"\n🔍 Model Details for: {machine_id}")
        print("=" * 80)
        
        print(f"\n📊 Metadata:")
        print(f"  Version: {model_data.get('model_version', 'unknown')}")
        print(f"  Training Count: {model_data.get('training_count', 0)}")
        print(f"  Total Samples Processed: {model_data.get('total_samples', 0)}")
        print(f"  Anomalies Detected: {model_data.get('anomaly_count', 0)}")
        
        if model_data.get('last_training_time'):
            from datetime import datetime
            last_trained = datetime.fromtimestamp(model_data['last_training_time'])
            print(f"  Last Trained: {last_trained.strftime('%Y-%m-%d %H:%M:%S')}")
        
        print(f"\n🌲 Isolation Forest Parameters:")
        print(f"  Contamination: {model.contamination}")
        print(f"  Number of Estimators: {model.n_estimators}")
        print(f"  Max Samples: {model.max_samples}")
        print(f"  Number of Features: {model.n_features_in_}")
        
        print("\n✅ Model loaded successfully")
        
    except Exception as e:
        print(f"❌ Error inspecting model: {e}")


def delete_model(machine_id: str, models_dir: str = "models_data", confirm: bool = True):
    """
    Delete a model file.
    
    Args:
        machine_id: Machine identifier
        models_dir: Directory containing saved models
        confirm: Require confirmation before deletion
    """
    model_path = Path(models_dir) / f"{machine_id}_model.joblib"
    
    if not model_path.exists():
        print(f"❌ Model not found for machine: {machine_id}")
        return
    
    if confirm:
        response = input(f"⚠️  Delete model for {machine_id}? (yes/no): ")
        if response.lower() != 'yes':
            print("❌ Deletion cancelled")
            return
    
    try:
        model_path.unlink()
        print(f"✅ Model deleted: {machine_id}")
    except Exception as e:
        print(f"❌ Error deleting model: {e}")


def test_anomaly_injection(
    machine_id: str = "test-machine",
    redis_host: str = "localhost",
    redis_port: int = 6379,
    features_stream: str = "aiops:features"
):
    """
    Inject test feature vectors to test anomaly detection.
    
    Args:
        machine_id: Machine to test
        redis_host: Redis host
        redis_port: Redis port
        features_stream: Features stream name
    """
    try:
        r = redis.Redis(host=redis_host, port=redis_port, decode_responses=False)
        r.ping()
        print(f"✅ Connected to Redis at {redis_host}:{redis_port}")
    except Exception as e:
        print(f"❌ Failed to connect to Redis: {e}")
        return
    
    print(f"\n🧪 Testing anomaly detection for machine: {machine_id}")
    print("=" * 80)
    
    # Send normal samples for cold-start
    print(f"\n1️⃣  Sending 110 normal samples for cold-start warm-up...")
    
    for i in range(110):
        normal_feature = {
            'machine_id': machine_id,
            'timestamp': time.time(),
            'cpu_percent': np.random.uniform(30, 50),
            'memory_percent': np.random.uniform(50, 70),
            'disk_percent': np.random.uniform(60, 80),
            'cpu_mean': np.random.uniform(30, 50),
            'cpu_std': np.random.uniform(2, 8),
            'memory_mean': np.random.uniform(50, 70),
            'memory_std': np.random.uniform(3, 10),
            'cpu_rate_of_change': np.random.uniform(-2, 2),
            'memory_rate_of_change': np.random.uniform(-1, 1),
            'network_send_rate': np.random.uniform(100000, 500000),
            'network_recv_rate': np.random.uniform(200000, 800000),
            'system_pressure': np.random.uniform(15, 35),
            'failed_login_count': 0,
            'error_log_count': np.random.randint(0, 3),
            'warning_log_count': np.random.randint(0, 5),
            'window_size': 150
        }
        
        payload = {'payload': json.dumps(normal_feature)}
        r.xadd(features_stream, payload)
        
        if (i + 1) % 25 == 0:
            print(f"   Sent {i + 1} samples...")
    
    print("   ✅ Normal samples sent. Model should be training now.")
    
    # Wait for training
    print("\n⏳ Waiting 5 seconds for model training...")
    time.sleep(5)
    
    # Send more normal samples
    print("\n2️⃣  Sending 20 more normal samples...")
    
    for i in range(20):
        normal_feature = {
            'machine_id': machine_id,
            'timestamp': time.time(),
            'cpu_percent': np.random.uniform(30, 50),
            'memory_percent': np.random.uniform(50, 70),
            'disk_percent': np.random.uniform(60, 80),
            'cpu_mean': np.random.uniform(30, 50),
            'cpu_std': np.random.uniform(2, 8),
            'memory_mean': np.random.uniform(50, 70),
            'memory_std': np.random.uniform(3, 10),
            'cpu_rate_of_change': np.random.uniform(-2, 2),
            'memory_rate_of_change': np.random.uniform(-1, 1),
            'network_send_rate': np.random.uniform(100000, 500000),
            'network_recv_rate': np.random.uniform(200000, 800000),
            'system_pressure': np.random.uniform(15, 35),
            'failed_login_count': 0,
            'error_log_count': np.random.randint(0, 3),
            'warning_log_count': np.random.randint(0, 5),
            'window_size': 150
        }
        
        payload = {'payload': json.dumps(normal_feature)}
        r.xadd(features_stream, payload)
        time.sleep(0.1)
    
    print("   ✅ Normal samples sent")
    
    # Send anomalous samples
    print("\n3️⃣  Sending 5 ANOMALOUS samples (high CPU, memory, errors)...")
    
    for i in range(5):
        anomalous_feature = {
            'machine_id': machine_id,
            'timestamp': time.time(),
            'cpu_percent': np.random.uniform(95, 99),  # Very high!
            'memory_percent': np.random.uniform(90, 98),  # Very high!
            'disk_percent': np.random.uniform(85, 95),
            'cpu_mean': np.random.uniform(30, 50),
            'cpu_std': np.random.uniform(15, 25),  # High variance
            'memory_mean': np.random.uniform(50, 70),
            'memory_std': np.random.uniform(15, 25),  # High variance
            'cpu_rate_of_change': np.random.uniform(10, 20),  # Rapid change
            'memory_rate_of_change': np.random.uniform(8, 15),  # Rapid change
            'network_send_rate': np.random.uniform(5000000, 10000000),  # High traffic
            'network_recv_rate': np.random.uniform(5000000, 10000000),  # High traffic
            'system_pressure': np.random.uniform(85, 97),  # Very high pressure!
            'failed_login_count': np.random.randint(10, 30),  # Many failed logins!
            'error_log_count': np.random.randint(30, 60),  # Many errors!
            'warning_log_count': np.random.randint(20, 40),
            'window_size': 150
        }
        
        payload = {'payload': json.dumps(anomalous_feature)}
        r.xadd(features_stream, payload)
        print(f"   🚨 Sent anomalous sample {i+1}/5")
        time.sleep(0.5)
    
    print("\n✅ Test complete!")
    print("\n💡 Check the anomaly service logs for detection results")
    print(f"💡 Check Redis stream '{features_stream.replace('features', 'anomalies')}' for anomaly events")
    
    # Try to read anomalies
    try:
        anomalies_stream = features_stream.replace('features', 'anomalies')
        print(f"\n📊 Reading recent anomalies from {anomalies_stream}...")
        
        anomalies = r.xrevrange(anomalies_stream, count=10)
        
        if anomalies:
            print(f"\nFound {len(anomalies)} recent anomaly event(s):\n")
            for stream_id, data in anomalies:
                payload = json.loads(data[b'payload'])
                if payload['machine_id'] == machine_id:
                    print(f"  🚨 Anomaly: score={payload['anomaly_score']:.4f}, "
                          f"is_anomaly={payload['is_anomaly']}, "
                          f"top_features={list(payload['top_deviating_features'].keys())}")
        else:
            print("  No anomalies found (yet)")
    except Exception as e:
        print(f"  Could not read anomalies: {e}")


def main():
    """Main CLI entry point."""
    if len(sys.argv) < 2:
        print("AIOps Model Management Utilities")
        print("=" * 80)
        print("\nUsage:")
        print("  python model_utils.py list                  - List all models")
        print("  python model_utils.py inspect <machine_id>  - Inspect a model")
        print("  python model_utils.py delete <machine_id>   - Delete a model")
        print("  python model_utils.py test [machine_id]     - Test anomaly detection")
        return
    
    command = sys.argv[1].lower()
    
    if command == "list":
        list_models()
    
    elif command == "inspect":
        if len(sys.argv) < 3:
            print("❌ Usage: python model_utils.py inspect <machine_id>")
            return
        machine_id = sys.argv[2]
        inspect_model(machine_id)
    
    elif command == "delete":
        if len(sys.argv) < 3:
            print("❌ Usage: python model_utils.py delete <machine_id>")
            return
        machine_id = sys.argv[2]
        delete_model(machine_id)
    
    elif command == "test":
        machine_id = sys.argv[2] if len(sys.argv) >= 3 else "test-machine"
        test_anomaly_injection(machine_id=machine_id)
    
    else:
        print(f"❌ Unknown command: {command}")


if __name__ == "__main__":
    main()
