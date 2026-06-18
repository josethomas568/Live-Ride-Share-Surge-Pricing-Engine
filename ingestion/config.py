"""Central configuration for the ingestion layer.

Everything is overridable via environment variables so the same script runs
locally (against ``localhost:19092``) and inside the docker network
(against ``redpanda:9092``) without code changes.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env_float(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


def _env_int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class Settings:
    # --- Broker -----------------------------------------------------------
    # Use localhost:19092 from the host, redpanda:9092 from inside compose.
    bootstrap_servers: str = os.getenv("REDPANDA_BROKERS", "localhost:19092")
    rider_topic: str = os.getenv("RIDER_TOPIC", "rider_requests")
    driver_topic: str = os.getenv("DRIVER_TOPIC", "driver_pings")

    # --- Throughput (events per second, across all zones) -----------------
    rider_rate: float = _env_float("RIDER_RATE", 80.0)
    driver_rate: float = _env_float("DRIVER_RATE", 60.0)

    # 0 or negative -> run forever (until Ctrl-C).
    duration_seconds: int = _env_int("DURATION_SECONDS", 0)

    # --- "Messiness" knobs (probabilities, 0.0–1.0) -----------------------
    # Realistic networks deliver junk; the Spark job must survive all of it.
    p_late_event: float = _env_float("P_LATE_EVENT", 0.06)      # backdated ts
    p_missing_field: float = _env_float("P_MISSING_FIELD", 0.03)  # drop a key
    p_duplicate: float = _env_float("P_DUPLICATE", 0.02)        # resend event
    p_malformed: float = _env_float("P_MALFORMED", 0.01)        # non-JSON / bad types
    p_null_zone: float = _env_float("P_NULL_ZONE", 0.02)        # GPS dropout
    max_lateness_seconds: int = _env_int("MAX_LATENESS_SECONDS", 120)

    # --- Producer tuning --------------------------------------------------
    linger_ms: int = _env_int("LINGER_MS", 20)
    seed: int = _env_int("SEED", 0)  # 0 -> nondeterministic

    def summary(self) -> str:
        return (
            f"brokers={self.bootstrap_servers} "
            f"rider_rate={self.rider_rate}/s driver_rate={self.driver_rate}/s "
            f"duration={'inf' if self.duration_seconds <= 0 else self.duration_seconds}s "
            f"messy[late={self.p_late_event} miss={self.p_missing_field} "
            f"dup={self.p_duplicate} bad={self.p_malformed} nullzone={self.p_null_zone}]"
        )


settings = Settings()
