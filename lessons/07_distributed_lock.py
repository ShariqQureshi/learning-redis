"""Lesson 07 - Distributed lock: run a critical section on only one server at a time.

Example: two settlement workers must never settle the same batch twice.
SET key token NX PX ttl to acquire; a Lua compare-and-delete to release, so a worker
whose lock already expired can't delete the lock now held by someone else.
"""

import threading
import time

from redis_lab import DistributedLock, get_client

r = get_client()
settled = []


def settle_batch(worker: str) -> None:
    lock = DistributedLock(r, "lesson-settlement-batch-2026-12-08", ttl_ms=5000)
    if not lock.acquire(blocking=False):
        print(f"{worker}: batch is being settled by another worker, skipping")
        return
    try:
        print(f"{worker}: acquired lock, settling...")
        time.sleep(0.5)
        settled.append(worker)
    finally:
        lock.release()
        print(f"{worker}: released lock")


threads = [threading.Thread(target=settle_batch, args=(f"worker-{i}",)) for i in range(3)]
for t in threads:
    t.start()
for t in threads:
    t.join()
print("Batch settled by ->", settled)
