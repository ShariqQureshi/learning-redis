"""Lesson 04 - Sets and Sorted Sets (leaderboards).

Sets: unique members, fast membership checks, unions/intersections.
Sorted sets: members ordered by a score -> leaderboards, top-N, time-ordered indexes.
"""

from redis_lab import Leaderboard, get_client

r = get_client()

r.sadd("lesson:skills:ali", "csharp", "redis", "sql")
r.sadd("lesson:skills:sara", "python", "redis", "rabbitmq")
print("Ali knows redis?   ->", r.sismember("lesson:skills:ali", "redis"))
print("Common skills      ->", r.sinter("lesson:skills:ali", "lesson:skills:sara"))
print("All skills         ->", sorted(r.sunion("lesson:skills:ali", "lesson:skills:sara")))
r.delete("lesson:skills:ali", "lesson:skills:sara")

lb = Leaderboard(r, "lesson-merchants")
for merchant, volume in [("daraz", 920), ("foodpanda", 870), ("careem", 640), ("bykea", 310)]:
    lb.set_score(merchant, volume)
lb.add_points("careem", 300)  # careem processes more payments -> 940
print("Top 3              ->", lb.top(3))
print("Rank of foodpanda  ->", lb.rank("foodpanda"))
print("Around foodpanda   ->", lb.around("foodpanda", 1))
r.delete(lb.key)
