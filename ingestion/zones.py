"""City zone model.

Each zone has a geographic centre, a relative demand/supply weight, and a
diurnal pattern. Weights are sampled to decide which zone an event belongs to,
so some zones run hot (airport at night, downtown at rush hour) while others
stay quiet -- this is what produces interesting surge ratios downstream.
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass


@dataclass(frozen=True)
class Zone:
    zone_id: str
    name: str
    lat: float
    lon: float
    demand_weight: float   # relative rider-request volume
    supply_weight: float   # relative driver availability
    peak_hour: int         # local hour (0-23) of demand peak


# A compact, fictional-but-plausible city grid.
ZONES: list[Zone] = [
    Zone("Z01", "Downtown Core",     40.7128, -74.0060, 5.0, 3.0, 18),
    Zone("Z02", "Financial Dist",    40.7075, -74.0113, 4.0, 2.5, 9),
    Zone("Z03", "Midtown",           40.7549, -73.9840, 4.5, 3.5, 17),
    Zone("Z04", "Airport",           40.6413, -73.7781, 3.5, 1.5, 22),
    Zone("Z05", "University",        40.7291, -73.9965, 2.5, 2.0, 23),
    Zone("Z06", "Stadium",           40.8296, -73.9262, 2.0, 1.0, 21),
    Zone("Z07", "Riverside Res",     40.8000, -73.9500, 2.0, 3.0, 8),
    Zone("Z08", "Warehouse Outer",   40.6800, -73.9000, 1.0, 2.5, 7),
]

_ZONE_INDEX = {z.zone_id: z for z in ZONES}


def get_zone(zone_id: str) -> Zone | None:
    return _ZONE_INDEX.get(zone_id)


def _diurnal_factor(peak_hour: int, hour: float) -> float:
    """Smooth 0.3–1.0 multiplier peaking at ``peak_hour`` (24h wrap-around)."""
    delta = abs(hour - peak_hour)
    delta = min(delta, 24 - delta)  # circular distance
    return 0.3 + 0.7 * math.cos(delta / 24 * 2 * math.pi) ** 2


def pick_zone(rng: random.Random, hour: float, *, supply: bool = False) -> Zone:
    """Weighted random zone choice, modulated by time of day."""
    weights = []
    for z in ZONES:
        base = z.supply_weight if supply else z.demand_weight
        weights.append(base * _diurnal_factor(z.peak_hour, hour))
    return rng.choices(ZONES, weights=weights, k=1)[0]


def jitter_location(rng: random.Random, zone: Zone, radius_km: float = 1.2) -> tuple[float, float]:
    """Random point near a zone centre to mimic real GPS spread."""
    # ~111 km per degree latitude; scale longitude by cos(lat).
    r = radius_km * math.sqrt(rng.random())
    theta = rng.random() * 2 * math.pi
    dlat = (r / 111.0) * math.cos(theta)
    dlon = (r / (111.0 * math.cos(math.radians(zone.lat)))) * math.sin(theta)
    return round(zone.lat + dlat, 6), round(zone.lon + dlon, 6)
