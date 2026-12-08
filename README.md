# Learning Redis

![Python](https://img.shields.io/badge/python-3.10%2B-blue) ![Redis](https://img.shields.io/badge/redis-7.4-red) ![License](https://img.shields.io/badge/license-MIT-green)

A hands-on Redis course in **10 runnable lessons**, plus a small library of **production-grade patterns** I use in payment systems: cache-aside with stampede protection, distributed locks, atomic rate limiters, a reliable job queue with dead-lettering, secure sessions, leaderboards and durable event streams.

Every pattern is covered by integration tests that run against a real Redis server in CI.

---

## Lessons

| # | Lesson | Redis concepts |
| :-- | :--- | :--- |
| 01 | [Strings & expiry](lessons/01_strings_and_expiry.py) | `SET/GET`, `NX`, `EX`, `INCR`, `MSET/MGET`, OTP & idempotency keys |
| 02 | [Hashes & sessions](lessons/02_hashes_and_sessions.py) | `HSET/HGETALL/HINCRBY`, sliding-expiry sessions, id rotation |
| 03 | [Lists → reliable queue](lessons/03_lists_reliable_queue.py) | `LPUSH`, `LMOVE/BLMOVE`, ack/nack, retries, dead-letter list |
| 04 | [Sets & sorted sets](lessons/04_sets_and_sorted_sets.py) | `SADD/SINTER/SUNION`, `ZADD/ZINCRBY/ZREVRANGE`, leaderboards |
| 05 | [Cache-aside](lessons/05_cache_aside.py) | TTL + jitter, negative caching, single-flight rebuild |
| 06 | [Rate limiting](lessons/06_rate_limiting.py) | Fixed vs sliding window, Lua scripts, `SCAN` vs `KEYS` |
| 07 | [Distributed lock](lessons/07_distributed_lock.py) | `SET NX PX`, ownership tokens, safe release & extend |
| 08 | [Pub/Sub](lessons/08_pubsub.py) | `PUBLISH/SUBSCRIBE`, fire-and-forget semantics |
| 09 | [Streams & consumer groups](lessons/09_streams_consumer_groups.py) | `XADD MAXLEN`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`, DLQ |
| 10 | [Transactions & Lua](lessons/10_transactions_and_lua.py) | `MULTI/EXEC`, `WATCH` optimistic locking, atomic scripts |

---

## Pattern Library (`src/redis_lab`)

```mermaid
flowchart LR
    App[App servers] -->|get_or_set| Cache[RedisCache<br/>cache-aside + single-flight]
    App -->|hit| RL[Rate limiters<br/>Lua, server clock]
    App -->|acquire/release| Lock[DistributedLock<br/>token + Lua release]
    App -->|enqueue| Q[ReliableQueue]
    Q -->|LMOVE| W[Workers]
    W -->|ack| Done((done))
    W -->|nack x max| DLQ[(dead-letter)]
    App -->|XADD| S[EventStream]
    S -->|XREADGROUP| G[Consumer group]
```

| Module | What it solves |
| :--- | :--- |
| `cache.py` | Cache-aside + `@cached` decorator. One loader per missing key (no stampede), TTL jitter, caches `None`, **JSON only** |
| `lock.py` | Lock with an unguessable owner token. Release/extend are atomic compare-and-act Lua scripts |
| `rate_limiter.py` | Fixed and sliding window limiters as single Lua calls (race-free across servers) |
| `reliable_queue.py` | At-least-once job queue: visibility timeout, bounded retries, dead-letter list |
| `session_store.py` | Sessions in hashes, sliding expiry, stores only `SHA-256(session_id)`, id rotation |
| `leaderboard.py` | Top-N, rank, "players around me" with sorted sets |
| `streams.py` | Durable events with consumer groups, stale-message reclaim, poison-message DLQ |
| `pubsub.py` | JSON pub/sub with size limits; malformed messages don't crash subscribers |

---

## Quick Start

```bash
cp .env.example .env              # set a strong REDIS_PASSWORD (and the same in the URLs)
docker compose up -d              # Redis 7.4 on 127.0.0.1:6379 (add --profile ui for RedisInsight)

python -m venv .venv
# Windows: .venv\Scripts\activate    Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# PowerShell: Get-Content .env | foreach { if ($_ -match '^(\w+)=(.*)$') { Set-Item "env:$($matches[1])" $matches[2] } }
# bash:       set -a; source .env; set +a
python lessons/01_strings_and_expiry.py
pytest
```

---

## Security Notes

- **No pickle:** the cache stores JSON only. Unpickling data from a shared cache lets anyone who can write to Redis run code in your app.
- **Locks can't be stolen:** release and extend check the owner's random token atomically, so a worker whose lock expired can't delete a lock someone else now holds.
- **No infinite retry loops:** the queue and the stream both cap delivery attempts and move poison messages to a dead-letter store.
- **Sessions:** 256-bit random ids; Redis only holds their SHA-256, so a leaked dump can't hijack sessions. Rotate the id after login to stop session fixation.
- **Key injection:** `key()` validates every part (no spaces, newlines, wildcards or huge keys).
- **Bounded inputs:** payload and message size limits, and `top()`/`around()` cap result sizes.
- **Docker:** password required (`requirepass`), ports bound to `127.0.0.1`, dangerous commands (`FLUSHALL`, `CONFIG`, `DEBUG`) disabled, memory capped.
- **Tests are safe to run:** they refuse to `FLUSHDB` anything other than DB 15.
- CI runs `ruff`, `bandit` and `pip-audit`.

For production use TLS (`rediss://`), ACL users with least privilege, and keep Redis off the public internet.

## License
MIT
