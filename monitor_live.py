#!/usr/bin/env python
"""Monitor real-time incoming logs with IP addresses."""

import redis
import json
from datetime import datetime

# Connect to Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

print("\n" + "="*80)
print("LIVE AGENT LOG MONITOR (Waiting for new logs...)")
print("="*80)
print("\n📌 TIP: Restart agents to see source_ip in logs\n")

# Get current stream position
last_metrics_id = r.xrevrange('aiops:metrics', count=1)
last_logs_id = r.xrevrange('aiops:logs', count=1)

last_metrics_id = last_metrics_id[0][0] if last_metrics_id else '0'
last_logs_id = last_logs_id[0][0] if last_logs_id else '0'

print(f"Starting from Metrics ID: {last_metrics_id}")
print(f"Starting from Logs ID: {last_logs_id}\n")

try:
    while True:
        # Check for new metrics
        new_metrics = r.xrange('aiops:metrics', min=f"({last_metrics_id}", count=5)
        if new_metrics:
            print(f"\n🟢 NEW METRICS RECEIVED")
            for stream_id, data in new_metrics:
                try:
                    payload = json.loads(data.get('payload', '{}'))
                    machine_id = payload.get('machine_id', 'unknown')
                    source_ip = payload.get('source_ip', 'NOT_SET')
                    timestamp = payload.get('server_timestamp', 0)
                    ts_readable = datetime.fromtimestamp(timestamp).strftime('%H:%M:%S') if timestamp else 'N/A'
                    
                    print(f"  Machine: {machine_id} | IP: {source_ip} | Time: {ts_readable}")
                except:
                    pass
                last_metrics_id = stream_id
        
        # Check for new logs
        new_logs = r.xrange('aiops:logs', min=f"({last_logs_id}", count=5)
        if new_logs:
            print(f"\n🔵 NEW LOGS RECEIVED")
            for stream_id, data in new_logs:
                try:
                    payload = json.loads(data.get('payload', '{}'))
                    machine_id = payload.get('machine_id', 'unknown')
                    timestamp = payload.get('server_timestamp', 0)
                    ts_readable = datetime.fromtimestamp(timestamp).strftime('%H:%M:%S') if timestamp else 'N/A'
                    
                    for log in payload.get('logs', []):
                        message = log.get('message', '')
                        source = log.get('source', '')
                        additional = log.get('additional_data', {})
                        source_ip = additional.get('source_ip', 'NOT_SET')
                        
                        print(f"  [{ts_readable}] {machine_id} | IP: {source_ip}")
                        print(f"    └─ {source}: {message[:70]}")
                        if source_ip != 'NOT_SET':
                            print(f"    ✅ SOURCE_IP FOUND!")
                except:
                    pass
                last_logs_id = stream_id
        
        # Small sleep to prevent tight loop
        import time
        time.sleep(1)

except KeyboardInterrupt:
    print("\n\nMonitoring stopped.")
