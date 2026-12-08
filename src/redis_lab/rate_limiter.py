"""Rate limiters implemented as atomic Lua scripts (no race between check and update)."""

from __future__ import annotations

import secrets
from dataclasses import dataclass

import redis

from .client import key as make_key


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    remaining: int
    retry_after_ms: int


_FIXED_WINDOW = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
local ttl = redis.call('PTTL', KEYS[1])
if ttl < 0 then redis.call('PEXPIRE', KEYS[1], ARGV[2]); ttl = tonumber(ARGV[2]) end
return {current, ttl}
"""

# Uses the Redis server clock so app servers with skewed clocks agree.
_SLIDING_WINDOW = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])
if count < limit then
  redis.call('ZADD', KEYS[1], now, now .. '-' .. ARGV[3])
  redis.call('PEXPIRE', KEYS[1], window)
  return {1, limit - count - 1, 0}
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local retry = window - (now - tonumber(oldest[2]))
return {0, 0, retry}
"""


class FixedWindowRateLimiter:
    """``limit`` requests per ``window_ms``. Cheap (one counter) but allows bursts at window edges."""

    def __init__(self, client: redis.Redis, name: str, limit: int, window_ms: int):
        if limit <= 0 or window_ms <= 0:
            raise ValueError("limit and window_ms must be positive")
        self.r, self.name, self.limit, self.window_ms = client, name, limit, window_ms
        self._script = client.register_script(_FIXED_WINDOW)

    def hit(self, identity: str) -> RateLimitResult:
        current, ttl = self._script(keys=[make_key("rl", "fw", self.name, identity)], args=[self.limit, self.window_ms])
        allowed = current <= self.limit
        return RateLimitResult(allowed, max(0, self.limit - current), 0 if allowed else int(ttl))


class SlidingWindowRateLimiter:
    """Exact sliding window using a sorted set of request timestamps. No edge bursts."""

    def __init__(self, client: redis.Redis, name: str, limit: int, window_ms: int):
        if limit <= 0 or window_ms <= 0:
            raise ValueError("limit and window_ms must be positive")
        self.r, self.name, self.limit, self.window_ms = client, name, limit, window_ms
        self._script = client.register_script(_SLIDING_WINDOW)

    def hit(self, identity: str) -> RateLimitResult:
        allowed, remaining, retry = self._script(
            keys=[make_key("rl", "sw", self.name, identity)],
            args=[self.window_ms, self.limit, secrets.token_hex(8)],
        )
        return RateLimitResult(bool(allowed), int(remaining), int(retry))
