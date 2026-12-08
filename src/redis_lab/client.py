"""Connection helper. Configuration comes from the environment, never from code."""

from __future__ import annotations

import os
import re

import redis

_KEY_PART = re.compile(r"^[A-Za-z0-9_.:@-]{1,128}$")


def get_client(url: str | None = None, **overrides) -> redis.Redis:
    """Create a client from ``REDIS_URL`` (e.g. ``redis://:password@localhost:6379/0``).

    Use ``rediss://`` for TLS in production.
    """
    options = {
        "decode_responses": True,
        "socket_timeout": 5,
        "socket_connect_timeout": 5,
        "health_check_interval": 30,
        "retry_on_timeout": True,
    }
    options.update(overrides)
    return redis.Redis.from_url(url or os.getenv("REDIS_URL", "redis://localhost:6379/0"), **options)


def key(*parts: object) -> str:
    """Build a namespaced key like ``app:user:42``.

    Parts are validated so user input can't inject spaces, newlines, wildcards
    or giant keys into the keyspace.
    """
    if not parts:
        raise ValueError("key() needs at least one part")
    clean = []
    for part in parts:
        text = str(part)
        if not _KEY_PART.fullmatch(text):
            raise ValueError(f"Invalid key part: {text[:40]!r}")
        clean.append(text)
    return ":".join(clean)
