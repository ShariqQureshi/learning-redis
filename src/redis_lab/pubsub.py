"""Pub/Sub helpers. Fire-and-forget: subscribers that are offline miss messages
(use Streams when you need durability)."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from typing import Any

import redis

MAX_MESSAGE_BYTES = 64 * 1024


def publish(client: redis.Redis, channel: str, message: dict[str, Any]) -> int:
    body = json.dumps(message, separators=(",", ":"))
    if len(body.encode()) > MAX_MESSAGE_BYTES:
        raise ValueError("Message too large")
    return client.publish(channel, body)  # returns number of subscribers that received it


def listen(
    client: redis.Redis, *channels: str, timeout: float = 5.0, max_messages: int | None = None
) -> Iterator[dict]:
    """Yield decoded messages until ``timeout`` seconds pass without traffic."""
    pubsub = client.pubsub(ignore_subscribe_messages=True)
    pubsub.subscribe(*channels)
    received = 0
    last = time.monotonic()
    try:
        while time.monotonic() - last < timeout:
            msg = pubsub.get_message(timeout=0.2)
            if msg is None:
                continue
            last = time.monotonic()
            try:
                data = json.loads(msg["data"])
            except (TypeError, ValueError):
                continue  # ignore malformed messages instead of crashing the subscriber
            yield {"channel": msg["channel"], "data": data}
            received += 1
            if max_messages and received >= max_messages:
                return
    finally:
        pubsub.close()
