"""Distributed lock (single Redis instance) with ownership tokens.

Common bugs this avoids:
* Deleting someone else's lock after our TTL expired -> release checks the token atomically.
* Locks held forever after a crash -> every lock has a TTL.
* Long jobs outliving the TTL -> ``extend()`` lets the owner renew safely.

For multi-node Redis (Redlock) or strict fencing, use a database / ZooKeeper / etcd.
"""

from __future__ import annotations

import secrets
import time

import redis

from .client import key as make_key

_RELEASE = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
_EXTEND = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end"
)


class LockError(RuntimeError):
    pass


class LockNotAcquiredError(LockError):
    pass


class LockNotOwnedError(LockError):
    pass


class DistributedLock:
    def __init__(self, client: redis.Redis, name: str, ttl_ms: int = 10_000):
        if ttl_ms <= 0:
            raise ValueError("ttl_ms must be positive")
        self.r = client
        self.key = make_key("lock", name)
        self.ttl_ms = ttl_ms
        self.token: str | None = None

    def acquire(self, blocking: bool = True, timeout: float = 5.0, retry_interval: float = 0.05) -> bool:
        token = secrets.token_hex(16)  # unguessable, unique per acquisition
        deadline = time.monotonic() + timeout
        while True:
            if self.r.set(self.key, token, nx=True, px=self.ttl_ms):
                self.token = token
                return True
            if not blocking or time.monotonic() >= deadline:
                return False
            time.sleep(retry_interval)

    def release(self) -> None:
        if self.token is None:
            raise LockNotOwnedError("Lock was never acquired")
        released = self.r.eval(_RELEASE, 1, self.key, self.token)
        self.token = None
        if not released:
            raise LockNotOwnedError("Lock expired or is owned by someone else")

    def extend(self, ttl_ms: int | None = None) -> None:
        if self.token is None or not self.r.eval(_EXTEND, 1, self.key, self.token, ttl_ms or self.ttl_ms):
            raise LockNotOwnedError("Cannot extend a lock we do not own")

    @property
    def owned(self) -> bool:
        return self.token is not None and self.r.get(self.key) == self.token

    def __enter__(self) -> DistributedLock:  # noqa: PYI034
        if not self.acquire():
            raise LockNotAcquiredError(f"Could not acquire {self.key}")
        return self

    def __exit__(self, *exc) -> None:
        self.release()
