#!/usr/bin/env python
"""Extract detailed logs from Redis streams."""

import redis
import json
from datetime import datetime

# Connect to Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

print("=" * 100)
print("DETAILED LOG CONTENTS FROM REMOTE MACHINES")
print("=" * 100)

# Get all logs
logs = r.xrange('aiops:logs', count=100)

# Group by machine
logs_by_machine = {}
for stream_id, data in logs:
    try:
        payload = json.loads(data.get('payload', '{}'))
        machine_id = payload.get('machine_id', 'unknown')
        
        if machine_id not in logs_by_machine:
            logs_by_machine[machine_id] = []
        
        logs_by_machine[machine_id].append({
            'stream_id': stream_id,
            'timestamp': payload.get('server_timestamp', 0),
            'logs': payload.get('logs', [])
        })
    except Exception as e:
        print(f"Parse error: {e}")

# Display by machine
for machine_id in sorted(logs_by_machine.keys()):
    entries = logs_by_machine[machine_id]
    print(f"\n{'='*100}")
    print(f"🖥️  MACHINE: {machine_id}")
    print(f"   Total log entries received: {len(entries)}")
    print(f"{'='*100}")
    
    # Show recent logs from this machine
    for i, entry in enumerate(entries[-10:], 1):  # Last 10 entries
        timestamp = entry['timestamp']
        ts_readable = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S') if timestamp else 'N/A'
        stream_id = entry['stream_id']
        
        print(f"\n  [{i}] Stream ID: {stream_id}")
        print(f"      Received at: {ts_readable}")
        
        for log_entry in entry['logs']:
            level = log_entry.get('level', 'INFO')
            message = log_entry.get('message', '')
            source = log_entry.get('source', 'unknown')
            additional = log_entry.get('additional_data', {})
            
            print(f"      └─ [{level:8s}] {source}: {message}")
            if additional:
                print(f"         └─ Data: {additional}")

print(f"\n{'='*100}")
print("\n⚠️  NOTE: The streams contain machine_id, not IP addresses.")
print("    If you need the source IP, agents should include it in their 'additional_data' field.")
print("=" * 100)
