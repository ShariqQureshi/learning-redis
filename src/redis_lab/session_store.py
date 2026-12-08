"""Server-side sessions in hashes with sliding expiry.

The session id given to the browser is a random 256-bit token. Redis only stores
its SHA-256 hash, so someone who can read the Redis keyspace (or a backup) still
can't hijack live sessions.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets

import redis

from .client import key as make_key


class SessionStore:
    def __init__(self, client: redis.Redis, ttl_seconds: int = 1800, max_fields: int = 50):
        self.r = client
        self.ttl = ttl_seconds
        self.max_fields = max_fields

    @staticmethod
    def _key(session_id: str) -> str:
        digest = hashlib.sha256(session_id.encode()).hexdigest()
        return make_key("session", digest)

    def create(self, user_id: str, **data: str) -> str:
        if len(data) + 1 > self.max_fields:
            raise ValueError("Too many session fields")
        session_id = secrets.token_urlsafe(32)
        k = self._key(session_id)
        pipe = self.r.pipeline()
        pipe.hset(k, mapping={"user_id": user_id, **{f: str(v) for f, v in data.items()}})
        pipe.expire(k, self.ttl)
        pipe.execute()
        return session_id

    def get(self, session_id: str, touch: bool = True) -> dict[str, str] | None:
        if not session_id or len(session_id) > 128:
            return None
        k = self._key(session_id)
        data = self.r.hgetall(k)
        if not data:
            return None
        if touch:
            self.r.expire(k, self.ttl)  # sliding expiration
        return data

    def update(self, session_id: str, **fields: str) -> bool:
        k = self._key(session_id)
        if not self.r.exists(k):
            return False
        if self.r.hlen(k) + len(fields) > self.max_fields:
            raise ValueError("Too many session fields")
        self.r.hset(k, mapping={f: str(v) for f, v in fields.items()})
        return True

    def destroy(self, session_id: str) -> bool:
        return bool(self.r.delete(self._key(session_id)))

    def rotate(self, session_id: str) -> str | None:
        """Issue a new id for the same data (do this after login to stop session fixation)."""
        old_key = self._key(session_id)
        new_id = secrets.token_urlsafe(32)
        try:
            self.r.rename(old_key, self._key(new_id))
        except redis.ResponseError:
            return None  # old session no longer exists
        self.r.expire(self._key(new_id), self.ttl)
        return new_id

    @staticmethod
    def same(a: str, b: str) -> bool:
        return hmac.compare_digest(a.encode(), b.encode())
