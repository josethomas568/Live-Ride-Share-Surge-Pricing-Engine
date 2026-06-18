"""Prometheus exporter for live surge state.

Grafana can't draw a geomap straight from Redis hashes, so this sidecar polls
the ``surge:zone:*`` keys and republishes them as Prometheus gauges carrying the
zone's lat/lon as labels. The Geomap panel then plots a marker per zone coloured
by ``surge_multiplier``.

Exposes on :9108/metrics
    surge_multiplier{zone,zone_name,lat,lon}
    zone_demand{zone}
    zone_supply{zone}
    supply_demand_ratio{zone}
    surge_zones_active
    surge_last_update_age_seconds   (data freshness / pipeline liveness)
"""
from __future__ import annotations

import os
import time

import redis
from prometheus_client import Gauge, start_http_server

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
PORT = int(os.getenv("EXPORTER_PORT", "9108"))
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "5"))

surge_g = Gauge("surge_multiplier", "Live surge multiplier per zone",
                ["zone", "zone_name", "lat", "lon"])
demand_g = Gauge("zone_demand", "Active rider demand per zone", ["zone"])
supply_g = Gauge("zone_supply", "Available driver supply per zone", ["zone"])
ratio_g = Gauge("supply_demand_ratio", "Supply / demand per zone", ["zone"])
active_g = Gauge("surge_zones_active", "Zones with fresh surge data")
age_g = Gauge("surge_last_update_age_seconds", "Seconds since last pipeline update")


def scrape_once(client: redis.Redis) -> None:
    # Clear stale series so zones that expired in Redis disappear from the map.
    surge_g.clear(); demand_g.clear(); supply_g.clear(); ratio_g.clear()

    keys = list(client.scan_iter(match="surge:zone:*", count=100))
    active = 0
    for key in keys:
        h = client.hgetall(key)
        if not h:
            continue
        zone = h.get("zone_id", key.split(":")[-1])
        lat, lon = h.get("lat", ""), h.get("lon", "")
        surge_g.labels(zone, h.get("zone_name", zone), lat, lon).set(
            float(h.get("surge_multiplier", 1.0)))
        demand_g.labels(zone).set(float(h.get("demand", 0)))
        supply_g.labels(zone).set(float(h.get("supply", 0)))
        ratio_g.labels(zone).set(float(h.get("supply_demand_ratio", 0)))
        active += 1

    active_g.set(active)
    meta = client.hgetall("surge:meta")
    if meta.get("last_update_ms"):
        age = max(0.0, time.time() - int(meta["last_update_ms"]) / 1000)
        age_g.set(age)


def main() -> None:
    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    start_http_server(PORT)
    print(f"[exporter] serving :{PORT}/metrics, polling redis {REDIS_HOST}:{REDIS_PORT} "
          f"every {POLL_SECONDS}s")
    while True:
        try:
            scrape_once(client)
        except Exception as exc:  # never die on a transient redis blip
            print(f"[exporter] scrape error: {exc!r}")
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
