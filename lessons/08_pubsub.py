"""Lesson 08 - Pub/Sub: broadcast notifications.

Every subscriber online gets every message. Offline subscribers miss it:
use Pub/Sub for live notifications / cache invalidation, Streams for durable events.
"""

import threading
import time

from redis_lab import get_client
from redis_lab.pubsub import listen, publish

r = get_client()


def subscriber(name: str) -> None:
    for msg in listen(r, "lesson:notifications", timeout=2, max_messages=2):
        print(f"[{name}] got {msg['data']}")


threads = [threading.Thread(target=subscriber, args=(n,)) for n in ("dashboard", "mobile-push")]
for t in threads:
    t.start()
time.sleep(0.3)  # give subscribers time to connect

print("delivered to", publish(r, "lesson:notifications", {"event": "payment.received", "amount": 2500}), "subscribers")
publish(r, "lesson:notifications", {"event": "payment.refunded", "amount": 500})
for t in threads:
    t.join()
