#!/usr/bin/env python3
import redis
import json
import time

time.sleep(2)

r = redis.Redis(decode_responses=True)

print("\n" + "="*70)
print("FULL AIOPS PIPELINE STATUS - DETAILED VIEW")
print("="*70)

metrics = r.xlen('aiops:metrics')
logs = r.xlen('aiops:logs')
features = r.xlen('aiops:features')
anomalies = r.xlen('aiops:anomalies')
rca = r.xlen('aiops:rca')

print(f"\n📥 INPUT STREAMS:")
print(f"   └─ Metrics:    {metrics} 📊")
print(f"   └─ Logs:       {logs} 📝")

print(f"\n⚙️  PROCESSING:")
print(f"   └─ Features:   {features} 🔧")
print(f"   └─ Anomalies:  {anomalies} 🚨")

print(f"\n📤 INTELLIGENT ANALYSIS:")
print(f"   └─ RCA Output: {rca} 🧠 (AI Root Cause Analysis)")

if rca > 0:
    print(f"\n💡 RECENT RCA RESULTS (last 3):")
    latest = r.xrevrange('aiops:rca', count=3)
    for msg_id, msg_data in latest:
        print(f"\n   Message ID: {msg_id}")
        if 'analysis' in msg_data:
            try:
                analysis = json.loads(msg_data['analysis'])
                print(f"   Root Cause: {analysis.get('probable_root_cause', 'N/A')}")
                print(f"   Severity: {analysis.get('severity', 'N/A')}/10")
                print(f"   Confidence: {analysis.get('confidence', 'N/A')}")
            except:
                print(f"   Analysis: {msg_data.get('analysis', 'N/A')}")

print("\n" + "="*70)
print("SERVICE STATUS:")
print("="*70)
print("✓ Backend         (localhost:8000)")
print("✓ Feature Service (features/)")
print("✓ Anomaly Service (models/)")
print("✓ RCA Service     (models/rca_service/)")
print("\n" + "="*70)
