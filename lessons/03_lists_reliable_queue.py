"""Lesson 03 - Lists as a reliable job queue.

LPUSH + RPOP is a queue, but if a worker crashes after RPOP the job is lost.
The fix: LMOVE the job into a 'processing' list, and only remove it on ack.
Failed jobs are retried a limited number of times, then dead-lettered,
so one bad message can never loop forever.
"""

from redis_lab import ReliableQueue, get_client

r = get_client()
q = ReliableQueue(r, "lesson-sms", max_attempts=3, visibility_timeout=5)

for n in ["03001111111", "03002222222", "bad-number"]:
    q.enqueue({"to": n, "text": "Your payment was received"})
print("Stats        ->", q.stats())

while (job := q.dequeue()) is not None:
    if job.payload["to"].isdigit():
        print("Sent SMS to  ->", job.payload["to"])
        q.ack(job)
    else:
        print("Failed       ->", job.payload["to"], "attempt", job.attempts + 1, "=>", q.nack(job, "invalid number"))

print("Stats        ->", q.stats())
print("Dead letters ->", q.dead_letters())
r.delete(q.pending, q.processing, q.dead, q.deadlines)
