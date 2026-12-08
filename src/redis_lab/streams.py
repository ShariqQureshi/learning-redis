"""Durable event log with consumer groups (Redis Streams).

* ``XADD ... MAXLEN ~`` caps memory.
* Consumer groups give each message to one consumer per group, with acks.
* Messages a crashed consumer never acked are reclaimed with ``XAUTOCLAIM``;
  after ``max_deliveries`` they go to a dead-letter stream instead of looping forever.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import redis

from .client import key as make_key


@dataclass
class StreamMessage:
    id: str
    data: dict[str, Any]


class EventStream:
    def __init__(self, client: redis.Redis, name: str, group: str, max_len: int = 10_000, max_deliveries: int = 5):
        self.r = client
        self.key = make_key("stream", name)
        self.dead_key = make_key("stream", name, "dead")
        self.group = group
        self.max_len = max_len
        self.max_deliveries = max_deliveries

    def ensure_group(self) -> None:
        try:
            self.r.xgroup_create(self.key, self.group, id="0", mkstream=True)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def publish(self, event_type: str, payload: dict[str, Any]) -> str:
        return self.r.xadd(
            self.key, {"type": event_type, "payload": json.dumps(payload)}, maxlen=self.max_len, approximate=True
        )

    @staticmethod
    def _decode(entries) -> list[StreamMessage]:
        out = []
        for msg_id, fields in entries:
            if fields is None:  # entry trimmed away
                continue
            out.append(
                StreamMessage(msg_id, {"type": fields.get("type"), "payload": json.loads(fields.get("payload", "{}"))})
            )
        return out

    def read(self, consumer: str, count: int = 10, block_ms: int | None = 1000) -> list[StreamMessage]:
        resp = self.r.xreadgroup(self.group, consumer, {self.key: ">"}, count=count, block=block_ms)
        return self._decode(resp[0][1]) if resp else []

    def ack(self, *ids: str) -> int:
        return self.r.xack(self.key, self.group, *ids)

    def pending_count(self) -> int:
        return self.r.xpending(self.key, self.group)["pending"]

    def reclaim(self, consumer: str, min_idle_ms: int = 30_000, count: int = 50) -> list[StreamMessage]:
        """Take over stale messages. Poison messages go to the dead-letter stream."""
        details = self.r.xpending_range(self.key, self.group, min="-", max="+", count=count, idle=min_idle_ms)
        for d in details:
            if d["times_delivered"] >= self.max_deliveries:
                entries = self.r.xrange(self.key, d["message_id"], d["message_id"])
                if entries:
                    fields = dict(entries[0][1])
                    fields["original_id"] = d["message_id"]
                    self.r.xadd(self.dead_key, fields, maxlen=self.max_len, approximate=True)
                self.ack(d["message_id"])
        _, claimed, *_ = self.r.xautoclaim(self.key, self.group, consumer, min_idle_ms, start_id="0-0", count=count)
        return self._decode(claimed)

    def dead_letters(self, count: int = 10) -> list[StreamMessage]:
        return self._decode(self.r.xrange(self.dead_key, count=count))
