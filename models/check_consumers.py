import redis
r = redis.Redis()

# Check consumer group info
try:
    groups = r.xinfo_groups('aiops:features')
    print("Consumer Groups:")
    for group in groups:
        print(f"  Group: {group['name']}")
        print(f"  Consumers: {group['consumers']}")
        print(f"  Pending: {group['pending']}")
        print(f"  Last delivered ID: {group['last-delivered-id']}")
        print()
        
    # Check consumers
    consumers = r.xinfo_consumers('aiops:features', 'anomaly-detection')
    print("Consumers in anomaly-detection group:")
    for consumer in consumers:
        print(f"  Name: {consumer['name']}")
        print(f"  Pending: {consumer['pending']}")
        print(f"  Idle: {consumer['idle']} ms")
        print()
except Exception as e:
    print(f"Error: {e}")

# Get stream info
print(f"Stream length: {r.xlen('aiops:features')}")

# Get last few entries
entries = r.xrevrange('aiops:features', count=3)
print(f"\nLast 3 entries:")
for stream_id, data in entries:
    print(f"  ID: {stream_id}")
