"""Lesson 09 - Streams + consumer groups: a durable, Kafka-like event log.

* Producers XADD events (capped with MAXLEN so memory stays bounded).
* Each consumer group gets every event once; consumers in a group share the work.
* Un-acked events from a crashed consumer are reclaimed; repeated failures are dead-lettered.
"""

from redis_lab import EventStream, get_client

r = get_client()
stream = EventStream(r, "lesson-payments", group="ledger-service", max_deliveries=3)
stream.ensure_group()

for amount in (1200, 450, 9800):
    stream.publish("payment.authorized", {"amount": amount, "currency": "PKR"})

events = stream.read("ledger-worker-1", count=10, block_ms=500)
for e in events[:2]:
    print("processed", e.id, e.data)
    stream.ack(e.id)
print("left unacked (worker crashed) ->", stream.pending_count())

recovered = stream.reclaim("ledger-worker-2", min_idle_ms=0)
for e in recovered:
    print("worker-2 recovered", e.id, e.data)
    stream.ack(e.id)
print("pending now ->", stream.pending_count())
r.delete(stream.key, stream.dead_key)
