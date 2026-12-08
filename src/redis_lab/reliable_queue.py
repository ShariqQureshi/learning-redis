"""Reliable work queue on lists: no job is lost if a worker crashes, and no
poison message can loop forever.

    pending  --dequeue (LMOVE)-->  processing  --ack-->  (gone)
                                       |  nack / visibility timeout
                                       v
                        attempts < max ? pending : dead-letter
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from typing import Any

import redis

from .client import key as make_key

MAX_PAYLOAD_BYTES = 256 * 1024

# Move one job back to pending (or the dead-letter list) atomically.
_RETRY = """
local removed = redis.call('LREM', KEYS[1], 1, ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
if removed == 0 then return -1 end
local job = cjson.decode(ARGV[1])
job['attempts'] = (job['attempts'] or 0) + 1
if ARGV[3] ~= '' then job['last_error'] = ARGV[3] end
local encoded = cjson.encode(job)
if job['attempts'] >= tonumber(ARGV[2]) then
  redis.call('LPUSH', KEYS[3], encoded)
  return 0
end
redis.call('LPUSH', KEYS[2], encoded)
return 1
"""


@dataclass
class Job:
    id: str
    payload: Any
    attempts: int
    raw: str  # exact list element, needed to ack


class ReliableQueue:
    def __init__(self, client: redis.Redis, name: str, max_attempts: int = 3, visibility_timeout: float = 30.0):
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.r = client
        self.pending = make_key("queue", name, "pending")
        self.processing = make_key("queue", name, "processing")
        self.dead = make_key("queue", name, "dead")
        self.deadlines = make_key("queue", name, "deadlines")
        self.max_attempts = max_attempts
        self.visibility_timeout = visibility_timeout
        self._retry = client.register_script(_RETRY)

    def enqueue(self, payload: Any) -> str:
        job_id = uuid.uuid4().hex
        encoded = json.dumps({"id": job_id, "payload": payload, "attempts": 0}, separators=(",", ":"))
        if len(encoded.encode()) > MAX_PAYLOAD_BYTES:
            raise ValueError("Job payload too large")
        self.r.lpush(self.pending, encoded)
        return job_id

    def dequeue(self, timeout: float = 0) -> Job | None:
        """Atomically move the oldest job to *processing*. ``timeout`` > 0 blocks (BLMOVE)."""
        if timeout > 0:
            raw = self.r.blmove(self.pending, self.processing, timeout, "RIGHT", "LEFT")
        else:
            raw = self.r.lmove(self.pending, self.processing, "RIGHT", "LEFT")
        if raw is None:
            return None
        self.r.zadd(self.deadlines, {raw: time.time() + self.visibility_timeout})
        data = json.loads(raw)
        return Job(data["id"], data["payload"], data.get("attempts", 0), raw)

    def ack(self, job: Job) -> bool:
        pipe = self.r.pipeline()
        pipe.lrem(self.processing, 1, job.raw)
        pipe.zrem(self.deadlines, job.raw)
        removed, _ = pipe.execute()
        return bool(removed)

    def nack(self, job: Job, error: str = "") -> str:
        """Retry the job, or dead-letter it after ``max_attempts``. Returns the outcome."""
        result = self._retry(
            keys=[self.processing, self.pending, self.dead, self.deadlines],
            args=[job.raw, self.max_attempts, error[:500]],
        )
        return {1: "retried", 0: "dead-lettered", -1: "not-found"}[int(result)]

    def requeue_expired(self) -> int:
        """Recover jobs from crashed workers (visibility timeout passed). Run periodically."""
        moved = 0
        for raw in self.r.zrangebyscore(self.deadlines, "-inf", time.time(), start=0, num=100):
            if (
                self._retry(
                    keys=[self.processing, self.pending, self.dead, self.deadlines],
                    args=[raw, self.max_attempts, "visibility timeout"],
                )
                >= 0
            ):
                moved += 1
        return moved

    def stats(self) -> dict[str, int]:
        pipe = self.r.pipeline()
        for k in (self.pending, self.processing, self.dead):
            pipe.llen(k)
        pending, processing, dead = pipe.execute()
        return {"pending": pending, "processing": processing, "dead": dead}

    def dead_letters(self, n: int = 10) -> list[dict]:
        return [json.loads(x) for x in self.r.lrange(self.dead, 0, max(0, min(n, 1000)) - 1)]
