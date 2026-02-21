import redis
r = redis.Redis()

# Delete the streams
try:
    r.delete('aiops:features')
    r.delete('aiops:anomalies')
    print("Streams deleted successfully")
except Exception as e:
    print(f"Error: {e}")
