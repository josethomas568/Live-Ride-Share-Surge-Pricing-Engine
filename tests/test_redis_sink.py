"""Redis sink tests. Run: pip install pytest fakeredis && pytest"""
import os
import sys
from datetime import datetime, timedelta

import fakeredis
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stream_processing"))
from redis_sink import write_batch  # noqa: E402

T0 = datetime(2026, 1, 1, 12, 0, 0)


@pytest.fixture
def client():
    return fakeredis.FakeRedis(decode_responses=True)


def row(zone, surge=2.0, window=0):
    start = T0 + timedelta(seconds=30 * window)
    return {"zone_id": zone, "demand": 4, "supply": 2, "supply_demand_ratio": 0.5,
            "surge_multiplier": surge, "window_start": start,
            "window_end": start + timedelta(seconds=30)}


def test_older_window_never_overwrites_a_newer_one(client):
    write_batch([row("Z01", 3.0, window=2)], client)
    assert write_batch([row("Z01", 1.0, window=1)], client) == 0
    assert client.hget("surge:zone:Z01", "surge_multiplier") == "3.0"


def test_replay_is_idempotent(client):
    batch = [row("Z01"), row("Z02", 4.0)]
    write_batch(batch, client)
    before = client.zrange("surge:ranking", 0, -1, withscores=True)
    write_batch(batch, client)
    assert client.zrange("surge:ranking", 0, -1, withscores=True) == before


def test_zones_are_counted_once_per_batch(client):
    assert write_batch([row("Z01", window=0), row("Z01", window=1)], client) == 1
    assert client.hget("surge:meta", "zones_active") == "1"


def test_expired_zone_leaves_the_ranking(client):
    write_batch([row("Z01", 5.0), row("Z02")], client)
    client.delete("surge:zone:Z01")  # what the TTL does
    write_batch([row("Z02", window=1)], client)
    assert client.zrange("surge:ranking", 0, -1) == ["Z02"]
    assert client.hget("surge:meta", "zones_active") == "1"


def test_row_without_a_zone_is_skipped(client):
    assert write_batch([row(None)], client) == 0
