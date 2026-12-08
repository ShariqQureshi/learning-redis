import os

import pytest
import redis

from redis_lab import get_client

TEST_URL = os.getenv("REDIS_TEST_URL", "redis://localhost:6379/15")


@pytest.fixture
def r():
    client = get_client(TEST_URL)
    try:
        client.ping()
    except redis.exceptions.ConnectionError:
        pytest.skip(f"Redis not reachable at {TEST_URL} (run: docker compose up -d)")
    # Safety net: tests wipe their database, so refuse anything except a dedicated test DB.
    db = client.connection_pool.connection_kwargs.get("db", 0)
    if int(db) != 15 and os.getenv("REDIS_TEST_ALLOW_FLUSH") != "1":
        pytest.exit(f"Refusing to FLUSHDB on db {db}; point REDIS_TEST_URL at /15", returncode=2)
    client.flushdb()
    yield client
    client.flushdb()
    client.close()
