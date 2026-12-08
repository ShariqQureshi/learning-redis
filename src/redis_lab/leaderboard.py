"""Leaderboard on a sorted set: O(log N) updates and rank lookups."""

from __future__ import annotations

import redis

from .client import key as make_key


class Leaderboard:
    def __init__(self, client: redis.Redis, name: str):
        self.r = client
        self.key = make_key("leaderboard", name)

    def add_points(self, member: str, points: float) -> float:
        return float(self.r.zincrby(self.key, points, member))

    def set_score(self, member: str, score: float) -> None:
        self.r.zadd(self.key, {member: score})

    def top(self, n: int = 10) -> list[tuple[str, float]]:
        n = max(1, min(n, 1000))  # bound the response size
        return [(m, float(s)) for m, s in self.r.zrevrange(self.key, 0, n - 1, withscores=True)]

    def rank(self, member: str) -> int | None:
        """1-based rank, highest score first."""
        r = self.r.zrevrank(self.key, member)
        return None if r is None else r + 1

    def score(self, member: str) -> float | None:
        s = self.r.zscore(self.key, member)
        return None if s is None else float(s)

    def around(self, member: str, radius: int = 2) -> list[tuple[int, str, float]]:
        rank = self.r.zrevrank(self.key, member)
        if rank is None:
            return []
        radius = max(0, min(radius, 100))
        start = max(0, rank - radius)
        rows = self.r.zrevrange(self.key, start, rank + radius, withscores=True)
        return [(start + i + 1, m, float(s)) for i, (m, s) in enumerate(rows)]

    def remove(self, member: str) -> bool:
        return bool(self.r.zrem(self.key, member))
