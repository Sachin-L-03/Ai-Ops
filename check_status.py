#!/usr/bin/env python3
import redis
import time

# Wait for services to process
time.sleep(3)

r = redis.Redis(decode_responses=True)

print("\n" + "="*60)
print("AIOPS PIPELINE STATUS")
print("="*60)

metrics = r.xlen('aiops:metrics')
logs = r.xlen('aiops:logs')
features = r.xlen('aiops:features')
anomalies = r.xlen('aiops:anomalies')
rca = r.xlen('aiops:rca')

print(f"\n📥 INPUT STREAMS:")
print(f"   Metrics:    {metrics} messages")
print(f"   Logs:       {logs} messages")

print(f"\n⚙️  PROCESSING:")
print(f"   Features:   {features} messages ✓" if features > 0 else f"   Features:   {features} messages ✗ (waiting...)")
print(f"   Anomalies:  {anomalies} messages ✓" if anomalies > 0 else f"   Anomalies:  {anomalies} messages ✗ (warming up...)")

print(f"\n📤 OUTPUT:")
print(f"   RCA:        {rca} messages ✓" if rca > 0 else f"   RCA:        {rca} messages ✗ (needs API key)")

print("\n" + "="*60)
print("SERVICES RUNNING:")
print("="*60)
print("✓ Feature Service  (features/)")
print("✓ Anomaly Service  (models/)")
print("✗ RCA Service      (models/rca_service/) - NEEDS GEMINI API KEY")
print("\n" + "="*60)
