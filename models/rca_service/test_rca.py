#!/usr/bin/env python3
"""Test script for RCA service - publishes test anomaly and monitors results."""

import redis
import json
import time
from datetime import datetime

# Connect to Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

print("=" * 60)
print("RCA Service Test Script")
print("=" * 60)

# Create and publish a test anomaly
test_anomaly = {
    'machine_id': 'server-test-01',
    'timestamp': datetime.now().isoformat(),
    'anomaly_type': 'cpu_spike',
    'anomaly_score': '0.92',
    'affected_metrics': json.dumps(['cpu_percent', 'memory_percent'])
}

print("\n1. Publishing test anomaly...")
entry_id = r.xadd('aiops:anomalies', test_anomaly)
print(f"   ✓ Anomaly published with ID: {entry_id}")
print(f"   Machine: {test_anomaly['machine_id']}")
print(f"   Type: {test_anomaly['anomaly_type']}")
print(f"   Score: {test_anomaly['anomaly_score']}")

# Also publish some test feature data
print("\n2. Publishing test feature data...")
for i in range(5):
    feature_data = {
        'machine_id': 'server-test-01',
        'timestamp': datetime.now().isoformat(),
        'cpu_percent': str(85 + i * 2),
        'memory_percent': str(70 + i),
        'network_bytes_sent': str(1000000 + i * 10000)
    }
    r.xadd('aiops:features', feature_data)
print(f"   ✓ Published 5 feature samples")

# Publish some test logs
print("\n3. Publishing test log data...")
log_messages = [
    {'level': 'ERROR', 'message': 'Application failed to connect to database'},
    {'level': 'WARNING', 'message': 'High CPU usage detected'},
    {'level': 'ERROR', 'message': 'Failed login attempt from user admin'},
    {'level': 'CRITICAL', 'message': 'Out of memory error in service'}
]

for log in log_messages:
    log_data = {
        'machine_id': 'server-test-01',
        'timestamp': datetime.now().isoformat(),
        'level': log['level'],
        'message': log['message']
    }
    r.xadd('aiops:logs', log_data)
print(f"   ✓ Published {len(log_messages)} log entries")

print("\n4. Waiting for RCA service to process (15 seconds)...")
time.sleep(15)

# Check for RCA results
print("\n5. Checking for RCA results...")
try:
    results = r.xrevrange('aiops:rca', '+', '-', count=1)
    
    if results:
        result_id, result_data = results[0]
        print(f"\n   ✓ RCA Result Found (ID: {result_id})")
        print("   " + "-" * 56)
        
        # Parse and display the result
        full_result = json.loads(result_data.get('full_result', '{}'))
        rca = full_result.get('rca', {})
        
        print(f"   Machine ID: {result_data.get('machine_id')}")
        print(f"   Anomaly ID: {result_data.get('anomaly_id')}")
        print(f"   Processed At: {result_data.get('processed_at')}")
        print(f"   Processing Time: {result_data.get('processing_time_ms')} ms")
        print(f"\n   ROOT CAUSE:")
        print(f"   {rca.get('probable_root_cause')}")
        print(f"\n   Affected Components: {', '.join(rca.get('affected_components', []))}")
        print(f"   Severity: {rca.get('severity')}/10")
        print(f"   Confidence: {rca.get('confidence')}")
        print(f"   Escalate to Human: {rca.get('escalate_to_human')}")
        
        print(f"\n   IMMEDIATE ACTIONS:")
        for i, action in enumerate(rca.get('immediate_actions', []), 1):
            print(f"   {i}. {action}")
        
        print("\n" + "=" * 60)
        print("✓ Test completed successfully!")
        print("=" * 60)
    else:
        print("\n   ⚠ No RCA results found yet.")
        print("   The service may still be processing or not running.")
        print("   Check rca_service.log for details.")
        
except Exception as e:
    print(f"\n   ✗ Error checking results: {e}")

print("\nTo view all RCA results:")
print("  redis-cli XRANGE aiops:rca - +")
