#!/usr/bin/env python
"""Check incoming logs from remote agents."""

import redis
import json

# Connect to Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

print("=" * 80)
print("INCOMING AGENT LOGS CHECK")
print("=" * 80)

# Check metrics stream
metrics_count = r.xlen('aiops:metrics')
logs_count = r.xlen('aiops:logs')

print(f"\n📊 METRICS STREAM: {metrics_count} entries")
print(f"📝 LOGS STREAM: {logs_count} entries")

if metrics_count == 0 and logs_count == 0:
    print("\n⚠️  NO DATA RECEIVED YET")
    print("\nMake sure:")
    print("  1. Agent config.json has correct backend_url: http://192.168.46.1:8000")
    print("  2. Agent config.json has correct api_key: demo_key_12345")
    print("  3. Agent is running: python agent.py")
    print("  4. Check agent.log on remote machine for errors")
else:
    # Show recent metrics
    if metrics_count > 0:
        print("\n--- Recently Received METRICS ---")
        metrics = r.xrange('aiops:metrics', count=5)
        for stream_id, data in metrics:
            try:
                payload = json.loads(data.get('payload', '{}'))
                machine_id = payload.get('machine_id', 'unknown')
                print(f"  [{stream_id}] Machine: {machine_id}")
            except:
                print(f"  [{stream_id}] (parse error)")
    
    # Show recent logs
    if logs_count > 0:
        print("\n--- Recently Received LOGS ---")
        logs = r.xrange('aiops:logs', count=5)
        for stream_id, data in logs:
            try:
                payload = json.loads(data.get('payload', '{}'))
                machine_id = payload.get('machine_id', 'unknown')
                log_count = payload.get('log_count', 0)
                print(f"  [{stream_id}] Machine: {machine_id}, Log entries: {log_count}")
            except:
                print(f"  [{stream_id}] (parse error)")

print("\n" + "=" * 80)
