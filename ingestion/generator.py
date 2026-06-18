"""Asynchronous high-throughput event generator.

Simulates two concurrent firehoses -- rider requests and driver pings -- across
city zones and publishes them to Redpanda over the Kafka protocol via aiokafka.

Design notes
------------
* Two independent producer coroutines share one ``AIOKafkaProducer`` (it is
  fully async/thread-safe for concurrent ``send``).
* Throughput is rate-controlled with a Poisson-ish sleep so the stream looks
  bursty rather than metronomic.
* Events are deliberately *messy* (see ``config.Settings``): late timestamps,
  dropped fields, duplicates, GPS dropouts, and outright malformed payloads.
  The downstream Spark job is responsible for surviving all of it -- that is the
  whole point of the watermarking + schema-tolerance work in Sprint 2.
* Messages are keyed by ``zone_id`` so all events for a zone land on the same
  partition, preserving per-zone ordering for the windowed aggregation.

Run:
    python -m ingestion.generator
"""
from __future__ import annotations

import asyncio
import json
import random
import signal
import time
import uuid
from datetime import datetime, timezone

try:
    from aiokafka import AIOKafkaProducer
except ImportError as exc:  # pragma: no cover - dependency hint
    raise SystemExit(
        "aiokafka is not installed. Run: pip install -r requirements.txt"
    ) from exc

from .config import settings
from .zones import jitter_location, pick_zone

# ---------------------------------------------------------------------------
# Module state
# ---------------------------------------------------------------------------
_rng = random.Random(settings.seed or None)
_shutdown = asyncio.Event()

# Rolling counters for the heartbeat log.
_stats = {"rider": 0, "driver": 0, "late": 0, "malformed": 0, "dropped_field": 0,
          "duplicate": 0, "errors": 0}


def _now_ms() -> int:
    return int(time.time() * 1000)


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def _maybe_late_ts(now_ms: int) -> int:
    """Occasionally backdate an event to mimic delayed network delivery."""
    if _rng.random() < settings.p_late_event:
        _stats["late"] += 1
        lag = _rng.randint(1, settings.max_lateness_seconds) * 1000
        return now_ms - lag
    return now_ms


def _apply_messiness(event: dict) -> dict | bytes:
    """Inject realistic corruption. May return raw bytes for malformed cases."""
    # 1) Outright malformed payload -> not valid JSON / wrong types.
    if _rng.random() < settings.p_malformed:
        _stats["malformed"] += 1
        choice = _rng.random()
        if choice < 0.5:
            return b'{"event_id": "' + uuid.uuid4().hex.encode() + b'", "ts": NaN,}'
        # numeric where a string belongs, etc.
        event["event_ts"] = "not-a-timestamp"
        event["lat"] = "??"

    # 2) GPS dropout -> null zone/location.
    if _rng.random() < settings.p_null_zone:
        event["zone_id"] = None
        event["lat"] = None
        event["lon"] = None

    # 3) Randomly drop a non-critical field.
    if _rng.random() < settings.p_missing_field:
        _stats["dropped_field"] += 1
        droppable = [k for k in ("lat", "lon", "rider_id", "driver_id",
                                 "vehicle_type", "status") if k in event]
        if droppable:
            event.pop(_rng.choice(droppable))

    return event


def _make_rider_event(now_ms: int) -> dict:
    hour = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).hour
    zone = pick_zone(_rng, hour, supply=False)
    lat, lon = jitter_location(_rng, zone)
    ts = _maybe_late_ts(now_ms)
    return {
        "event_id": uuid.uuid4().hex,
        "event_type": "rider_request",
        "rider_id": f"R{_rng.randint(10_000, 99_999)}",
        "zone_id": zone.zone_id,
        "lat": lat,
        "lon": lon,
        "status": _rng.choices(
            ["requested", "searching", "cancelled"], weights=[0.8, 0.15, 0.05]
        )[0],
        "event_ts": _iso(ts),
        "event_ts_ms": ts,
        "ingest_ts_ms": now_ms,
    }


def _make_driver_event(now_ms: int) -> dict:
    hour = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).hour
    zone = pick_zone(_rng, hour, supply=True)
    lat, lon = jitter_location(_rng, zone)
    ts = _maybe_late_ts(now_ms)
    return {
        "event_id": uuid.uuid4().hex,
        "event_type": "driver_ping",
        "driver_id": f"D{_rng.randint(1_000, 9_999)}",
        "zone_id": zone.zone_id,
        "lat": lat,
        "lon": lon,
        "vehicle_type": _rng.choices(
            ["standard", "xl", "premium"], weights=[0.7, 0.2, 0.1]
        )[0],
        "status": _rng.choices(
            ["available", "en_route", "occupied"], weights=[0.6, 0.2, 0.2]
        )[0],
        "event_ts": _iso(ts),
        "event_ts_ms": ts,
        "ingest_ts_ms": now_ms,
    }


def _serialize(payload: dict | bytes) -> bytes:
    if isinstance(payload, (bytes, bytearray)):
        return bytes(payload)
    return json.dumps(payload).encode("utf-8")


def _key_for(event: dict | bytes) -> bytes | None:
    if isinstance(event, dict):
        zid = event.get("zone_id")
        return zid.encode() if isinstance(zid, str) else None
    return None


async def _rate_sleep(rate: float) -> None:
    """Exponential inter-arrival gap -> Poisson stream at ``rate`` events/s."""
    if rate <= 0:
        await asyncio.sleep(0.5)
        return
    await asyncio.sleep(_rng.expovariate(rate))


async def _stream(producer: "AIOKafkaProducer", *, topic: str, rate: float,
                  factory, label: str) -> None:
    """Generic producer loop for one event kind."""
    while not _shutdown.is_set():
        try:
            now_ms = _now_ms()
            event = factory(now_ms)
            payload = _apply_messiness(event)
            data = _serialize(payload)
            key = _key_for(payload)

            await producer.send(topic, value=data, key=key)
            _stats[label] += 1

            # Occasionally resend the exact same event (at-least-once reality).
            if _rng.random() < settings.p_duplicate:
                _stats["duplicate"] += 1
                await producer.send(topic, value=data, key=key)

            await _rate_sleep(rate)
        except asyncio.CancelledError:
            break
        except Exception as exc:  # keep the firehose alive on transient errors
            _stats["errors"] += 1
            print(f"[{label}] send error: {exc!r}")
            await asyncio.sleep(0.25)


async def _heartbeat() -> None:
    last = dict(_stats)
    while not _shutdown.is_set():
        await asyncio.sleep(5)
        delta_r = _stats["rider"] - last["rider"]
        delta_d = _stats["driver"] - last["driver"]
        print(
            f"[hb] rider={_stats['rider']} (+{delta_r}) "
            f"driver={_stats['driver']} (+{delta_d}) "
            f"late={_stats['late']} dup={_stats['duplicate']} "
            f"malformed={_stats['malformed']} dropped={_stats['dropped_field']} "
            f"errors={_stats['errors']} | ~{(delta_r + delta_d) / 5:.0f} ev/s"
        )
        last = dict(_stats)


def _install_signal_handlers(loop: asyncio.AbstractEventLoop) -> None:
    def _trigger():
        if not _shutdown.is_set():
            print("\n[shutdown] signal received, draining...")
            _shutdown.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _trigger)
        except NotImplementedError:  # e.g. Windows
            signal.signal(sig, lambda *_: _trigger())


async def run() -> None:
    print(f"[start] surge generator | {settings.summary()}")
    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop)

    producer = AIOKafkaProducer(
        bootstrap_servers=settings.bootstrap_servers,
        linger_ms=settings.linger_ms,
        acks="all",
        enable_idempotence=True,
        client_id="surge-generator",
    )
    await producer.start()
    print("[start] producer connected")

    tasks = [
        asyncio.create_task(_stream(
            producer, topic=settings.rider_topic, rate=settings.rider_rate,
            factory=_make_rider_event, label="rider")),
        asyncio.create_task(_stream(
            producer, topic=settings.driver_topic, rate=settings.driver_rate,
            factory=_make_driver_event, label="driver")),
        asyncio.create_task(_heartbeat()),
    ]

    if settings.duration_seconds > 0:
        async def _timer():
            await asyncio.sleep(settings.duration_seconds)
            _shutdown.set()
        tasks.append(asyncio.create_task(_timer()))

    try:
        await _shutdown.wait()
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await producer.flush()
        await producer.stop()
        print(f"[done] totals: rider={_stats['rider']} driver={_stats['driver']} "
              f"late={_stats['late']} dup={_stats['duplicate']} "
              f"malformed={_stats['malformed']} errors={_stats['errors']}")


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
