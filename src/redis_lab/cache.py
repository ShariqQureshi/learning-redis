"""Cache-aside with JSON serialization, TTL jitter and stampede protection."""

from __future__ import annotations

import functools
import json
import random
import secrets
import time
from collections.abc import Callable
from typing import Any, TypeVar

import redis

from .client import key as make_key

T = TypeVar("T")
_rng = random.SystemRandom()

# Lua: delete the lock only if we still own it.
_RELEASE = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"


class RedisCache:
    """JSON-only cache. Values are wrapped as ``{"v": ...}`` so ``None`` can be cached too
    (negative caching protects the database from repeated lookups of missing rows).

    Pickle is deliberately not supported: unpickling data from a shared cache lets
    anyone with write access to Redis run code in your process.
    """

    def __init__(self, client: redis.Redis, namespace: str = "cache", default_ttl: int = 300, jitter: float = 0.1):
        self.r = client
        self.namespace = namespace
        self.default_ttl = default_ttl
        self.jitter = jitter

    def _key(self, name: str) -> str:
        return make_key(self.namespace, name)

    def _ttl(self, ttl: int | None) -> int:
        base = ttl or self.default_ttl
        # Spread expiries so thousands of keys written together don't all expire together.
        return max(1, int(base * (1 + _rng.uniform(-self.jitter, self.jitter))))

    def get(self, name: str) -> tuple[bool, Any]:
        raw = self.r.get(self._key(name))
        if raw is None:
            return False, None
        return True, json.loads(raw)["v"]

    def set(self, name: str, value: Any, ttl: int | None = None) -> None:
        self.r.set(self._key(name), json.dumps({"v": value}), ex=self._ttl(ttl))

    def invalidate(self, name: str) -> bool:
        return bool(self.r.delete(self._key(name)))

    def get_or_set(self, name: str, loader: Callable[[], T], ttl: int | None = None, wait_seconds: float = 5.0) -> T:
        """Return the cached value or load it once.

        Only one caller rebuilds a missing key (guarded by a short lock). The others
        poll briefly for the result instead of all hammering the database
        (the "cache stampede" / "dog-pile" problem).
        """
        hit, value = self.get(name)
        if hit:
            return value

        lock_key = self._key(name) + ":lock"
        token = secrets.token_hex(16)
        deadline = time.monotonic() + wait_seconds
        while True:
            if self.r.set(lock_key, token, nx=True, px=int(wait_seconds * 1000)):
                try:
                    hit, value = self.get(name)  # someone may have filled it meanwhile
                    if hit:
                        return value
                    value = loader()
                    self.set(name, value, ttl)
                    return value
                finally:
                    self.r.eval(_RELEASE, 1, lock_key, token)
            time.sleep(0.05)
            hit, value = self.get(name)
            if hit:
                return value
            if time.monotonic() >= deadline:
                return loader()  # fail open: correctness over cache efficiency


def cached(cache: RedisCache, ttl: int | None = None, key_fn: Callable[..., str] | None = None):
    """Decorator version of :meth:`RedisCache.get_or_set`.

    ``key_fn`` should build a key from the arguments, e.g. ``lambda user_id: f"user:{user_id}"``.
    """

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs) -> T:
            name = key_fn(*args, **kwargs) if key_fn else ":".join([fn.__name__, *map(str, args)])
            return cache.get_or_set(name, lambda: fn(*args, **kwargs), ttl)

        wrapper.invalidate = lambda *a, **kw: cache.invalidate(  # type: ignore[attr-defined]
            key_fn(*a, **kw) if key_fn else ":".join([fn.__name__, *map(str, a)])
        )
        return wrapper

    return decorator
