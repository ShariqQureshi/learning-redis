"""Lesson 02 - Hashes: objects with fields, and a secure session store.

A hash is a small map stored under one key. Ideal for user profiles, carts and sessions
because you can read/update single fields without rewriting the whole object.
"""

from redis_lab import SessionStore, get_client

r = get_client()

r.hset("lesson:user:42", mapping={"name": "Sara", "city": "Karachi", "wallet": "1500"})
r.hincrby("lesson:user:42", "wallet", -250)  # atomic field update
print("HGETALL      ->", r.hgetall("lesson:user:42"))
print("HGET city    ->", r.hget("lesson:user:42", "city"))
r.delete("lesson:user:42")

# SessionStore stores only a SHA-256 of the session id, uses sliding expiry,
# and can rotate ids after login (prevents session fixation).
store = SessionStore(r, ttl_seconds=900)
sid = store.create("user-42", role="merchant")
print("Session id   ->", sid[:10] + "... (given to the browser in an HttpOnly cookie)")
print("Session data ->", store.get(sid))
new_sid = store.rotate(sid)
print("After rotate -> old id valid?", store.get(sid) is not None, "| new id valid?", store.get(new_sid) is not None)
store.destroy(new_sid)
