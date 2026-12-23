# Live Ride-Share Surge Pricing Engine

A four-stage streaming pipeline: **async generator → Redpanda → PySpark → Redis**, with Grafana for visibility.

> ⚠️ **Local development only.** This stack ships with no authentication on
> Redpanda/Redis/Spark and publishes all ports to the host with default
> credentials (Grafana `admin`/`admin`, overridable via `.env`). Do **not**
> expose it to the public internet or run it as-is in production. Harden auth,
> network exposure, and secrets first.

```
 ingestion/ (asyncio)        Redpanda            PySpark Structured        Redis
 rider_requests  ───────►  rider_requests  ──►   Streaming (Sprint 2)  ──► surge:* (Sprint 3)
 driver_pings    ───────►  driver_pings         30s tumbling windows        sub-ms lookups
                                                 1-min watermark
```

## Status

| Sprint | Scope | State |
|--------|-------|-------|
| **1** | Local infra up; generator publishing raw events to Redpanda | ✅ done |
| **2** | PySpark consumes stream, applies windowed aggregations, prints to console | ✅ done |
| **3** | Redis sink + Grafana dashboards + fault-tolerance stress test | ✅ this delivery |

---

## Sprint 1 — what's here

```
docker-compose.yml      Redpanda (+console), Spark master/worker, Redis on surge-net
ingestion/
  config.py             env-driven settings (broker, rates, messiness knobs)
  zones.py              8-zone city model with diurnal demand/supply weights
  generator.py          asyncio firehose -> aiokafka producer
requirements.txt        aiokafka
Makefile                up / down / topics / generate helpers
.env.example            copy to .env to tune
```

## Quick start

```bash
# 1. Bring up the local stack
make up                 # or: docker compose up -d

# Topics (rider_requests, driver_pings, surge_multipliers) are created
# automatically by the topic-init service. Verify in the console:
#   http://localhost:8080

# 2. Install the generator deps and start the firehose (from the host)
make install
make generate           # REDPANDA_BROKERS=localhost:19092 python -m ingestion.generator
```

You should see a heartbeat every 5s:

```
[hb] rider=712 (+402) driver=531 (+298) late=44 dup=21 malformed=7 ... | ~140 ev/s
```

Watch the messages land in the Redpanda Console, or with rpk:

```bash
docker compose exec redpanda rpk topic consume rider_requests --num 5
```

### Endpoints

| Service | Host URL |
|---------|----------|
| Kafka API (host clients) | `localhost:19092` |
| Kafka API (in-network) | `redpanda:9092` |
| Redpanda Console | http://localhost:8080 |
| Spark master UI | http://localhost:8081 |
| Redis | `localhost:6379` |

> **Listener note:** Redpanda advertises two listeners. Use `localhost:19092`
> from your machine and `redpanda:9092` from other containers. Getting this
> wrong is the #1 cause of "connection works but producer hangs."

---

## Event schemas

`rider_requests`
```json
{
  "event_id": "df1c...", "event_type": "rider_request",
  "rider_id": "R23434", "zone_id": "Z04",
  "lat": 40.641032, "lon": -73.775875,
  "status": "requested",
  "event_ts": "2026-06-17T21:10:03+00:00",
  "event_ts_ms": 1750000203000, "ingest_ts_ms": 1750000203120
}
```

`driver_pings`
```json
{
  "event_id": "a91b...", "event_type": "driver_ping",
  "driver_id": "D4821", "zone_id": "Z02",
  "lat": 40.7075, "lon": -74.0113,
  "vehicle_type": "standard", "status": "available",
  "event_ts": "...", "event_ts_ms": 1750000203000, "ingest_ts_ms": 1750000203100
}
```

Messages are **keyed by `zone_id`** so a zone's events stay on one partition,
preserving ordering for the windowed supply/demand ratio in Sprint 2.
`event_ts_ms` is the **event time** Spark will watermark on; `ingest_ts_ms` lets
us measure end-to-end lag.

---

## Documented edge cases (intentional messiness)

The generator deliberately injects the failure modes a real mobile/network
fleet produces. Probabilities are tunable in `.env`. **Sprint 2's Spark job must
survive every one of these** — that's why they exist now.

| Edge case | Knob | Default | Downstream handling required |
|-----------|------|---------|------------------------------|
| **Late events** — timestamp backdated up to `MAX_LATENESS_SECONDS` | `P_LATE_EVENT` | 6% | 1-min watermark; events within bound still counted in their window |
| **Malformed payload** — non-JSON bytes / `NaN` / wrong types | `P_MALFORMED` | 1% | parse defensively; route unparseable to a dead-letter / drop, never crash |
| **GPS dropout** — `zone_id`/`lat`/`lon` all null | `P_NULL_ZONE` | 2% | filter null zones out of the ratio (or bucket as "unknown") |
| **Dropped field** — a non-critical key removed | `P_MISSING_FIELD` | 3% | tolerate missing columns; don't assume full schema |
| **Duplicates** — same event sent twice (at-least-once reality) | `P_DUPLICATE` | 2% | idempotent aggregation / dedupe on `event_id` |
| **Burstiness** — Poisson inter-arrival, not fixed cadence | (rate) | — | windows must handle uneven arrival |

Producer-side reliability: `acks=all` + `enable_idempotence=True` so the
generator itself doesn't add *accidental* duplicates on retry — the only dupes
are the ones we inject on purpose.

### Operational notes
- The generator never dies on a single send error; it logs, increments an error
  counter, backs off 250 ms, and continues.
- `SIGINT`/`SIGTERM` trigger a graceful drain: cancel streams, `flush()`, then
  `stop()` so no in-flight batch is lost.
- Throughput is rate-controlled per stream; bump `RIDER_RATE`/`DRIVER_RATE` for
  stress testing in Sprint 3.

---

## Validation performed

- `docker-compose.yml` parses as valid YAML.
- All `ingestion/` modules compile (`py_compile`).
- Logic dry-run against a stubbed producer (2s @ ~350 ev/s): produced valid
  JSON on both topics, all 8 zones active, and confirmed malformed / null-zone /
  dropped-field / duplicate / late events all appear at expected rates. Graceful
  shutdown drained cleanly.

> The full end-to-end run (real Redpanda) requires Docker on your machine — the
> build sandbox has no Docker daemon. `make up && make generate` is the live test.

---

## Sprint 2 — stream processing

```
stream_processing/
  surge_job.py            PySpark Structured Streaming job
  submit_surge_job.sh     spark-submit wrapper (pulls the Kafka connector)
```

### Run it

```bash
make up            # stack running (Sprint 1)
make generate &    # firehose into Redpanda (separate terminal is cleaner)
make stream        # submit the streaming job -> live windows on the console
```

Console output (update mode, every 10s trigger):

```
+-------------------+-------------------+-------+------+------+-------------------+----------------+
|window_start       |window_end         |zone_id|demand|supply|supply_demand_ratio|surge_multiplier|
+-------------------+-------------------+-------+------+------+-------------------+----------------+
|2026-06-17 21:10:00|2026-06-17 21:10:30|Z04    |89    |25    |0.281              |3.56            |
|2026-06-17 21:10:00|2026-06-17 21:10:30|Z08    |24    |37    |1.542              |1.0             |
+-------------------+-------------------+-------+------+------+-------------------+----------------+
```

### How it works

| Concern | Implementation |
|---------|----------------|
| **Event time** | windows on `event_ts_ms` (the device timestamp), not arrival time |
| **Late data** | `withWatermark("event_time", "1 minute")` — late events still counted if within bound, dropped beyond it |
| **Windowing** | 30-second **tumbling** windows (`F.window(..., "30 seconds")`) |
| **One stream** | subscribes to both topics; conditional counts in a single `groupBy(window, zone)` — no fragile stream-stream join |
| **Dedup** | `dropDuplicatesWithinWatermark(["event_id"])` physically removes injected duplicates before counting — exact (streaming forbids `countDistinct`), state bounded by the watermark |
| **Demand** | distinct rider requests with status `requested`/`searching` (cancelled excluded) |
| **Supply** | distinct driver pings with status `available` (en_route/occupied excluded) |
| **Surge** | `clamp(demand / max(supply,1), 1.0, 5.0)` → scarce drivers push the multiplier up |

### Messy-data handling (mirrors Sprint 1 edge cases)

`parse()` drops what it can't trust before aggregating: malformed JSON
(`from_json` → null struct), missing event time, and GPS dropouts (null
`zone_id`). Dropped `status` fields are coalesced to `"unknown"`.
`failOnDataLoss=false` keeps the query alive across topic recreation during
stress tests.

### Validation performed

- `surge_job.py` compiles; submit script passes `bash -n`.
- Transform logic validated by a pure-Python oracle replicating `parse()` +
  `compute_surge()` over **real generator output** (3s @ ~390 ev/s, 1181 msgs):
  malformed (7) and null-zone (19) events dropped, 30s window×zone rows formed
  across multiple windows, surge always within `[1.0, 5.0]`, duplicates collapsed
  by `event_id`. Hot zone (airport) surged to 3.56×, quiet zone held at 1.0×.

> PySpark isn't installable in the offline build sandbox, so the live Spark run
> (`make stream`) is your real test — it needs internet on first run to fetch the
> `spark-sql-kafka-0-10` connector jar (then cached).

---

## Sprint 3 — storage, visibility & fault tolerance

```
stream_processing/redis_sink.py     foreachBatch -> Redis (idempotent upsert)
monitoring/
  surge_exporter.py                 Redis surge state -> Prometheus (geo labels)
  prometheus.yml                    scrape: redpanda, redis, surge-exporter
  grafana/provisioning/...          datasource + dashboards + alerts auto-load
  grafana/provisioning/alerting/    pipeline-stall & no-active-zones alert rules
  grafana/dashboards/
    system_health.json              freshness, throughput, demand/supply, replication
    surge_map.json                  geomap markers + per-zone bar gauge + table
docs/fault_tolerance_review.md      the senior technical review
```

### Run it

```bash
make up                 # full stack incl. Prometheus + Grafana
make generate &         # firehose
make stream-redis       # SINK=both -> Redis + console
make surge-peek         # ZREVRANGE surge:ranking + HGETALL surge:zone:Z04
make dashboards         # prints Grafana/Prometheus URLs
```

| Service | URL |
|---------|-----|
| Grafana (admin/admin) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| surge exporter | http://localhost:9108/metrics |

### Redis layout (sub-ms API lookups)

```
surge:zone:{id}   HASH   surge_multiplier, demand, supply, ratio, window_*, lat, lon, ... (TTL 60s)
surge:ranking     ZSET   zone -> surge_multiplier (hot zones on top)
surge:meta        HASH   last_batch_id, last_update_ms, zones_active
channel surge:updates  PUBSUB  JSON per update
```

An API serves a zone's price with one `HGETALL surge:zone:{id}`.

### Alerting

Two alert rules auto-provision into Grafana (folder **Surge Alerts**):

- **Surge pipeline stalled** (critical) — fires when `surge_last_update_age_seconds`
  exceeds 30s (3× the 10s trigger) for 1m. This is the liveness canary: a stalled
  worker, lost checkpoint, or broker/Redis outage all surface here. `noData` also
  alerts, so a vanished metric counts as down.
- **No active surge zones** (warning) — fires when `surge_zones_active` is 0 for 2m.

Both route to Grafana's default contact point; point it at Slack/PagerDuty/email
under Alerting → Contact points (or add a provisioned contact point file).

### Sink correctness

The Redis write is **idempotent** (`HSET` overwrite keyed by zone) with a
**monotonic window guard** that rejects stale/re-ordered batches, so a replayed
micro-batch converges to identical state. Combined with `dropDuplicatesWithinWatermark`
upstream, neither duplicate delivery nor batch re-execution can inflate counts.
Full reasoning + the stress-test procedure: **[docs/fault_tolerance_review.md](docs/fault_tolerance_review.md)**.

### Fault-tolerance stress test (summary)

```bash
make stream-redis       # running
make kill-worker        # docker compose kill spark-worker
docker compose up -d spark-worker
```
Pass criteria: processing resumes from the last *uncommitted* batch, `window_end`
in Redis never regresses/repeats with a different value, and distinct-event counts
match a clean control run. See the review doc for the full checklist.

### Validation performed

- All `monitoring/` + `stream_processing/` modules compile; every YAML and both
  dashboard JSONs parse.
- `redis_sink.write_batch` tested against a fake Redis: confirmed **idempotent
  replay** (state unchanged), **window advance** (older→newer), **stale-window
  rejection** (monotonic guard), and ranking ZSET updates.
  These checks are in `tests/`: `pip install pytest fakeredis && pytest tests`.
- `surge_exporter.scrape_once` tested: surge gauge + geo labels populated and the
  freshness age gauge tracks `surge:meta`.

> Live Spark/Grafana/Prometheus runs need Docker (no daemon in the build sandbox).
> First `make stream-redis` fetches the Kafka connector jar; `surge-exporter` is
> built from `monitoring/Dockerfile.exporter`.

---

## Project complete

All three sprints delivered: async generator → Redpanda → PySpark
(1-min watermark, 30s tumbling windows) → Redis, with Prometheus/Grafana
visibility and a documented exactly-once recovery story.
