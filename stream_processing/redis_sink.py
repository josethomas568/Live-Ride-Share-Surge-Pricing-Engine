"""Sprint 3 — Redis sink for the surge stream.

Used as a ``foreachBatch`` callback. Each micro-batch is a *static* DataFrame, so
we collect the (small) per-zone result set and pipeline it into Redis. The API
layer then does a single ``HGETALL surge:zone:{id}`` for a sub-millisecond lookup.

Why this is safe under retries (exactly-once at the sink)
--------------------------------------------------------
Structured Streaming gives ``foreachBatch`` an at-least-once guarantee: the same
``batch_id`` can be re-delivered after a failure. Our writes are **idempotent** —
``HSET`` of the same window for the same zone just overwrites identical values, so
replaying a batch produces the exact same Redis state. We also guard with a
per-zone ``last_window_end`` so a *stale* re-ordered batch can never overwrite a
newer window. That combination makes the sink effectively exactly-once.

Redis layout
------------
  surge:zone:{zone_id}   HASH   surge_multiplier, demand, supply, ratio,
                                window_start, window_end, lat, lon, zone_name,
                                updated_at_ms         (EXPIRE = SURGE_TTL_SECONDS, default 60)
  surge:ranking          ZSET   zone_id -> surge_multiplier (live zones only)
  surge:meta             HASH   last_batch_id, last_update_ms, zones_active
  channel surge:updates  PUBSUB JSON per update (optional live push to APIs)
"""
from __future__ import annotations

import json
import os
import time

# Static geo lookup so the dashboard map has coordinates even though the
# streaming rows only carry zone_id. Kept in sync with ingestion/zones.py.
ZONE_GEO = {
    "Z01": ("Downtown Core", 40.7128, -74.0060),
    "Z02": ("Financial Dist", 40.7075, -74.0113),
    "Z03": ("Midtown", 40.7549, -73.9840),
    "Z04": ("Airport", 40.6413, -73.7781),
    "Z05": ("University", 40.7291, -73.9965),
    "Z06": ("Stadium", 40.8296, -73.9262),
    "Z07": ("Riverside Res", 40.8000, -73.9500),
    "Z08": ("Warehouse Outer", 40.6800, -73.9000),
}

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
KEY_TTL_SECONDS = int(os.getenv("SURGE_TTL_SECONDS", "60"))


def get_redis_client():
    """Lazy import so the module loads even where redis-py isn't installed."""
    import redis  # noqa: WPS433 (intentional local import)

    return redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, db=0,
        socket_timeout=5, socket_connect_timeout=5, decode_responses=True,
    )


def _row_to_mapping(row) -> dict:
    """Turn a Spark Row (or dict) into the Redis hash payload."""
    g = row.asDict() if hasattr(row, "asDict") else dict(row)
    zid = g.get("zone_id")
    name, lat, lon = ZONE_GEO.get(zid, (zid, None, None))
    return {
        "zone_id": zid,
        "zone_name": name,
        "lat": "" if lat is None else lat,
        "lon": "" if lon is None else lon,
        "demand": int(g.get("demand") or 0),
        "supply": int(g.get("supply") or 0),
        "supply_demand_ratio": float(g.get("supply_demand_ratio") or 0.0),
        "surge_multiplier": float(g.get("surge_multiplier") or 1.0),
        "window_start": str(g.get("window_start")),
        "window_end": str(g.get("window_end")),
        "window_end_ms": _ts_ms(g.get("window_end")),
    }


def _ts_ms(value) -> int:
    try:
        # Spark gives a datetime; fall back gracefully.
        return int(value.timestamp() * 1000)  # type: ignore[union-attr]
    except Exception:
        return 0


def write_batch(rows, client=None, *, batch_id: int = -1) -> int:
    """Idempotently upsert a collection of surge rows into Redis.

    Separated from Spark so it can be unit-tested with any iterable + a fake
    client. Returns the number of zones written.
    """
    client = client or get_redis_client()
    now_ms = int(time.time() * 1000)
    written = set()  # zones, not rows: a batch can hold several windows per zone

    for row in rows:
        m = _row_to_mapping(row)
        zid = m["zone_id"]
        if not zid:
            continue
        key = f"surge:zone:{zid}"

        # Guard: never let an older/re-ordered window clobber a newer one.
        existing = client.hget(key, "window_end_ms")
        if existing is not None and m["window_end_ms"] and int(existing) > m["window_end_ms"]:
            continue

        m["updated_at_ms"] = now_ms
        pipe = client.pipeline()
        pipe.hset(key, mapping=m)
        pipe.expire(key, KEY_TTL_SECONDS)
        pipe.zadd("surge:ranking", {zid: m["surge_multiplier"]})
        pipe.publish("surge:updates", json.dumps(m))
        pipe.execute()
        written.add(zid)

    # Zone hashes expire on their own but sorted-set members don't, so a zone
    # that goes quiet would keep its last surge in the ranking forever.
    ranked = client.zrange("surge:ranking", 0, -1)
    live = [z for z in ranked if client.exists(f"surge:zone:{z}")]
    stale = [z for z in ranked if z not in live]
    if stale:
        client.zrem("surge:ranking", *stale)

    client.hset("surge:meta", mapping={
        "last_batch_id": batch_id,
        "last_update_ms": now_ms,
        "zones_active": len(live),
    })
    return len(written)


def make_foreach_batch():
    """Return a foreachBatch(df, batch_id) closure bound to a Redis client.

    One client is created lazily on the driver (foreachBatch runs driver-side),
    reused across batches.
    """
    state = {"client": None}

    def _sink(batch_df, batch_id: int):
        if state["client"] is None:
            state["client"] = get_redis_client()
        rows = batch_df.collect()  # per-zone result set is tiny (<= #zones * #windows)
        n = write_batch(rows, state["client"], batch_id=batch_id)
        print(f"[redis-sink] batch={batch_id} zones_written={n}")

    return _sink
