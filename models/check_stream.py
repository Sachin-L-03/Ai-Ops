import redis
r = redis.Redis()
print(f"Stream length: {r.xlen('aiops:features')}")
info = r.xpending('aiops:features', 'anomaly-detection')
print(f"Pending messages: {info}")
