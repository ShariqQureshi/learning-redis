"""Lesson 05 - Cache-aside pattern with stampede protection.

1. Read from cache. 2. On a miss, load from the database. 3. Store in cache with a TTL.
Extras: TTL jitter, caching 'not found', JSON only (never pickle), single-flight rebuilds.
"""

import time

from redis_lab import RedisCache, cached, get_client

r = get_client()
cache = RedisCache(r, namespace="lesson-cache", default_ttl=60)


@cached(cache, ttl=60, key_fn=lambda merchant_id: f"merchant:{merchant_id}")
def load_merchant(merchant_id: int) -> dict:
    time.sleep(0.5)  # pretend this is a slow SQL Server query
    return {"id": merchant_id, "name": "Demo Store", "status": "active"}


for attempt in range(3):
    start = time.perf_counter()
    load_merchant(7)
    print(f"Call {attempt + 1}: {(time.perf_counter() - start) * 1000:7.1f} ms")

load_merchant.invalidate(7)  # e.g. after the merchant is updated
start = time.perf_counter()
load_merchant(7)
print(f"After invalidate: {(time.perf_counter() - start) * 1000:7.1f} ms (reloaded)")
cache.invalidate("merchant:7")
