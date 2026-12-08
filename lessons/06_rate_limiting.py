"""Lesson 06 - Rate limiting with atomic Lua scripts.

Fixed window: one INCR counter per window. Cheap, but allows 2x bursts at window edges.
Sliding window: sorted set of timestamps. Exact, slightly more memory.
Both run as Lua so check-and-update can't race between app servers.
"""

import time

from redis_lab import FixedWindowRateLimiter, SlidingWindowRateLimiter, get_client

r = get_client()

login = FixedWindowRateLimiter(r, "lesson-login", limit=3, window_ms=2000)
for i in range(5):
    res = login.hit("ip:203.0.113.9")
    print(f"login attempt {i + 1}: allowed={res.allowed} remaining={res.remaining} retry_after={res.retry_after_ms}ms")

api = SlidingWindowRateLimiter(r, "lesson-api", limit=5, window_ms=1000)
allowed = sum(api.hit("merchant:42").allowed for _ in range(8))
print(f"API burst: {allowed}/8 requests allowed in the first second")
time.sleep(1.05)
print("After 1 second, allowed again? ->", api.hit("merchant:42").allowed)
# SCAN (not KEYS) for cleanup: KEYS blocks the server on large datasets.
for k in r.scan_iter(match="rl:*:lesson-*", count=100):
    r.delete(k)
