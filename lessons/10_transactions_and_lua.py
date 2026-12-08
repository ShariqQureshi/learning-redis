"""Lesson 10 - Transactions (MULTI/EXEC + WATCH) and Lua scripts.

MULTI/EXEC runs commands as one atomic batch. WATCH adds optimistic locking:
if a watched key changes before EXEC, the transaction is aborted and we retry.
Lua scripts run atomically on the server - the simplest way to do read-modify-write.
"""

import redis

from redis_lab import get_client

r = get_client()
r.set("lesson:wallet:ali", 1000)
r.set("lesson:wallet:sara", 200)


def transfer(src: str, dst: str, amount: int) -> bool:
    """Optimistic transfer using WATCH. Never lets a balance go negative."""
    if amount <= 0:
        raise ValueError("amount must be positive")
    with r.pipeline() as pipe:
        while True:
            try:
                pipe.watch(src)
                balance = int(pipe.get(src) or 0)
                if balance < amount:
                    pipe.unwatch()
                    return False
                pipe.multi()
                pipe.decrby(src, amount)
                pipe.incrby(dst, amount)
                pipe.execute()
                return True
            except redis.WatchError:
                continue  # someone else changed the balance; retry with fresh data


print("transfer 300  ->", transfer("lesson:wallet:ali", "lesson:wallet:sara", 300))
print("transfer 5000 ->", transfer("lesson:wallet:ali", "lesson:wallet:sara", 5000), "(insufficient funds)")
print("balances      ->", r.mget("lesson:wallet:ali", "lesson:wallet:sara"))

# Same idea as a Lua script: atomic, one round-trip, no retry loop.
debit = r.register_script("""
local bal = tonumber(redis.call('GET', KEYS[1]) or '0')
local amt = tonumber(ARGV[1])
if amt <= 0 or bal < amt then return -1 end
return redis.call('DECRBY', KEYS[1], amt)
""")
print("lua debit 100 ->", debit(keys=["lesson:wallet:ali"], args=[100]))
print("lua debit 1e9 ->", debit(keys=["lesson:wallet:ali"], args=[10**9]), "(rejected)")
r.delete("lesson:wallet:ali", "lesson:wallet:sara")
