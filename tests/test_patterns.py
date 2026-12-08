import threading
import time

import pytest

from redis_lab import (
    DistributedLock,
    EventStream,
    FixedWindowRateLimiter,
    Leaderboard,
    LockNotAcquiredError,
    LockNotOwnedError,
    RedisCache,
    ReliableQueue,
    SessionStore,
    SlidingWindowRateLimiter,
    cached,
    key,
)
from redis_lab.pubsub import listen, publish


# ---------------------------------------------------------------- keys
def test_key_builder_rejects_injection():
    assert key("app", "user", 42) == "app:user:42"
    for bad in ["a b", "x\r\nFLUSHALL", "*", "", "k" * 200]:
        with pytest.raises(ValueError):
            key("app", bad)


# ---------------------------------------------------------------- cache
def test_cache_aside_hit_miss_and_none(r):
    cache = RedisCache(r, default_ttl=60)
    calls = []

    def load():
        calls.append(1)
        return {"name": "Ali"}

    assert cache.get_or_set("user:1", load) == {"name": "Ali"}
    assert cache.get_or_set("user:1", load) == {"name": "Ali"}
    assert len(calls) == 1
    assert cache.get_or_set("user:missing", lambda: None) is None
    assert cache.get("user:missing") == (True, None)  # negative cache
    assert 50 <= r.ttl("cache:user:1") <= 66  # jittered TTL


def test_cache_stampede_only_one_loader(r):
    cache = RedisCache(r)
    calls = []

    def slow_load():
        calls.append(1)
        time.sleep(0.3)
        return 42

    threads = [threading.Thread(target=lambda: cache.get_or_set("hot", slow_load)) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(calls) == 1


def test_cached_decorator_and_invalidate(r):
    cache = RedisCache(r)
    calls = []

    @cached(cache, ttl=30, key_fn=lambda uid: f"profile:{uid}")
    def profile(uid):
        calls.append(uid)
        return {"id": uid}

    profile(7)
    profile(7)
    assert calls == [7]
    profile.invalidate(7)
    profile(7)
    assert calls == [7, 7]


def test_cache_never_unpickles(r):
    r.set("cache:evil", b"\x80\x04cos\nsystem\n.")  # pickle-looking bytes
    with pytest.raises(ValueError):
        RedisCache(r).get("evil")


# ---------------------------------------------------------------- lock
def test_lock_mutual_exclusion_and_ownership(r):
    a = DistributedLock(r, "invoice-42", ttl_ms=2000)
    b = DistributedLock(r, "invoice-42", ttl_ms=2000)
    assert a.acquire(blocking=False)
    assert not b.acquire(blocking=False)
    with pytest.raises(LockNotOwnedError):
        b.release()
    a.release()
    assert b.acquire(blocking=False)
    b.release()


def test_lock_expired_owner_cannot_delete_new_owner(r):
    a = DistributedLock(r, "job", ttl_ms=100)
    a.acquire()
    time.sleep(0.2)  # a's lock expires
    b = DistributedLock(r, "job", ttl_ms=5000)
    assert b.acquire(blocking=False)
    with pytest.raises(LockNotOwnedError):
        a.release()  # must NOT delete b's lock
    assert b.owned
    b.extend(10_000)
    assert r.pttl(b.key) > 5000
    b.release()


def test_lock_context_manager(r):
    with DistributedLock(r, "ctx") as lock:
        assert lock.owned
        contender = DistributedLock(r, "ctx")
        assert not contender.acquire(blocking=False)
        contender.acquire = lambda: False  # simulate timeout without waiting 5s
        with pytest.raises(LockNotAcquiredError), contender:
            pass
    assert r.get("lock:ctx") is None


# ---------------------------------------------------------------- rate limiting
def test_fixed_window(r):
    rl = FixedWindowRateLimiter(r, "login", limit=3, window_ms=1000)
    results = [rl.hit("ip-1").allowed for _ in range(5)]
    assert results == [True, True, True, False, False]
    assert rl.hit("ip-2").allowed  # separate identity
    assert rl.hit("ip-1").retry_after_ms > 0


def test_sliding_window(r):
    rl = SlidingWindowRateLimiter(r, "api", limit=5, window_ms=500)
    assert all(rl.hit("user").allowed for _ in range(5))
    blocked = rl.hit("user")
    assert not blocked.allowed and 0 < blocked.retry_after_ms <= 500
    time.sleep(0.55)
    assert rl.hit("user").allowed


def test_rate_limiter_is_atomic_under_concurrency(r):
    rl = SlidingWindowRateLimiter(r, "burst", limit=20, window_ms=5000)
    allowed = []
    lock = threading.Lock()

    def worker():
        for _ in range(10):
            ok = rl.hit("same-user").allowed
            with lock:
                allowed.append(ok)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sum(allowed) == 20


# ---------------------------------------------------------------- leaderboard
def test_leaderboard(r):
    lb = Leaderboard(r, "season-1")
    for name, pts in [("ali", 50), ("sara", 80), ("omar", 65), ("zain", 10)]:
        lb.add_points(name, pts)
    lb.add_points("ali", 40)  # ali -> 90
    assert lb.top(2) == [("ali", 90.0), ("sara", 80.0)]
    assert lb.rank("omar") == 3
    assert [m for _, m, _ in lb.around("omar", 1)] == ["sara", "omar", "zain"]
    assert lb.rank("nobody") is None


# ---------------------------------------------------------------- queue
def test_reliable_queue_ack(r):
    q = ReliableQueue(r, "emails")
    q.enqueue({"to": "a@b.com"})
    q.enqueue({"to": "c@d.com"})
    job = q.dequeue()
    assert job.payload == {"to": "a@b.com"}  # FIFO
    assert q.stats() == {"pending": 1, "processing": 1, "dead": 0}
    assert q.ack(job)
    assert q.stats() == {"pending": 1, "processing": 0, "dead": 0}


def test_poison_message_goes_to_dead_letter(r):
    q = ReliableQueue(r, "payments", max_attempts=3)
    q.enqueue({"amount": -1})
    outcomes = []
    for _ in range(3):
        job = q.dequeue()
        outcomes.append(q.nack(job, "invalid amount"))
    assert outcomes == ["retried", "retried", "dead-lettered"]
    assert q.dequeue() is None
    dead = q.dead_letters()
    assert dead[0]["attempts"] == 3 and dead[0]["last_error"] == "invalid amount"


def test_crashed_worker_job_is_recovered(r):
    q = ReliableQueue(r, "reports", visibility_timeout=0.1)
    q.enqueue({"report": 1})
    q.dequeue()  # worker "crashes" without ack
    time.sleep(0.15)
    assert q.requeue_expired() == 1
    job = q.dequeue()
    assert job.payload == {"report": 1} and job.attempts == 1


def test_queue_rejects_huge_payload(r):
    with pytest.raises(ValueError):
        ReliableQueue(r, "big").enqueue("x" * 300_000)


# ---------------------------------------------------------------- sessions
def test_sessions(r):
    store = SessionStore(r, ttl_seconds=100)
    sid = store.create("user-1", role="admin")
    assert store.get(sid) == {"user_id": "user-1", "role": "admin"}
    assert sid not in "".join(r.keys("*"))  # only the hash is stored
    new_sid = store.rotate(sid)
    assert store.get(sid) is None and store.get(new_sid)["role"] == "admin"
    assert store.destroy(new_sid)
    assert store.get("forged") is None


# ---------------------------------------------------------------- pub/sub
def test_pubsub(r):
    received = []
    t = threading.Thread(target=lambda: received.extend(listen(r, "orders", timeout=2, max_messages=2)))
    t.start()
    time.sleep(0.3)
    r.publish("orders", "not json")  # ignored, doesn't crash the subscriber
    publish(r, "orders", {"id": 1})
    publish(r, "orders", {"id": 2})
    t.join()
    assert [m["data"]["id"] for m in received] == [1, 2]


# ---------------------------------------------------------------- streams
def test_streams_consumer_group_and_reclaim(r):
    s = EventStream(r, "payments", group="ledger", max_deliveries=2)
    s.ensure_group()
    s.ensure_group()  # idempotent
    s.publish("payment.settled", {"amount": 100})
    s.publish("payment.settled", {"amount": 200})

    batch = s.read("worker-1", count=10, block_ms=100)
    assert [m.data["payload"]["amount"] for m in batch] == [100, 200]
    s.ack(batch[0].id)
    assert s.pending_count() == 1

    # worker-1 dies; worker-2 reclaims the stale message
    time.sleep(0.05)
    claimed = s.reclaim("worker-2", min_idle_ms=10)
    assert [m.data["payload"]["amount"] for m in claimed] == [200]

    # it keeps failing -> dead-lettered after max_deliveries
    time.sleep(0.05)
    s.reclaim("worker-3", min_idle_ms=10)
    assert s.pending_count() == 0
    assert s.dead_letters()[0].data["payload"]["amount"] == 200
