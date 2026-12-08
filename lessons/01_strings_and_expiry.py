"""Lesson 01 - Strings, counters and expiry (TTL).

Strings are Redis' simplest type: a key holding up to 512 MB of bytes.
Concepts: SET/GET, SET NX (only if absent), EX/PX (expiry), INCR (atomic counters), TTL.
"""

from redis_lab import get_client

r = get_client()

r.set("lesson:greeting", "Assalam-o-Alaikum, Redis!")
print("GET          ->", r.get("lesson:greeting"))

# Expiry: perfect for OTPs, password-reset links, short-lived caches.
r.set("lesson:otp:03001234567", "482913", ex=120)
print("OTP TTL      ->", r.ttl("lesson:otp:03001234567"), "seconds left")

# NX = only set if the key doesn't exist (idempotency keys, simple locks).
first = r.set("lesson:idempotency:txn-1001", "processing", nx=True, ex=300)
second = r.set("lesson:idempotency:txn-1001", "processing", nx=True, ex=300)
print("SET NX twice ->", bool(first), bool(second), "(second request is a duplicate)")

# INCR is atomic: 1,000 app servers can increment safely without locks.
for _ in range(5):
    r.incr("lesson:page_views")
r.incrby("lesson:page_views", 10)
print("Page views   ->", r.get("lesson:page_views"))

# MSET / MGET: several keys in one round-trip.
r.mset({"lesson:fx:USD": "278.5", "lesson:fx:AED": "75.8"})
print("MGET         ->", r.mget("lesson:fx:USD", "lesson:fx:AED"))

r.delete(
    "lesson:greeting",
    "lesson:otp:03001234567",
    "lesson:idempotency:txn-1001",
    "lesson:page_views",
    "lesson:fx:USD",
    "lesson:fx:AED",
)
print("Cleaned up.")
