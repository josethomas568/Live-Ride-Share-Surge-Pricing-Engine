# Senior Technical Review — Checkpointing & Fault Tolerance

**System:** Live Ride-Share Surge Pricing Engine
**Scope of review:** Does the pipeline recover *exactly where it left off, without
duplicating data*, when a Spark worker (or the driver) crashes mid-stream?
**Verdict:** Yes — with one important nuance about *where* exactly-once holds and
where we rely on **idempotent writes** instead. Details below.

---

## 1. The guarantee, stated precisely

Spark Structured Streaming provides **end-to-end exactly-once** *for the engine's
internal state and offset tracking*, provided three conditions hold:

1. The **source is replayable** — it can re-serve records from a specific offset.
2. The **checkpoint** is on durable, shared storage.
3. The **sink is idempotent** (or transactional).

Our pipeline satisfies all three:

| Condition | How we meet it |
|-----------|----------------|
| Replayable source | Redpanda is a Kafka-compatible log; offsets are durable and re-readable. |
| Durable checkpoint | `checkpointLocation` → `/opt/checkpoints` (bind-mounted host dir, shared by master + worker). |
| Idempotent sink | Console is trivially safe; **Redis writes are idempotent `HSET` overwrites** keyed by zone (see §4). |

> Nuance worth flagging in review: Spark's *exactly-once* claim is strongest for
> file/Delta sinks that participate in its transactional commit protocol.
> `foreachBatch` (our Redis path) is **at-least-once at the sink boundary** — a
> batch can be re-executed after a crash. We close that gap with idempotency, not
> with a distributed transaction. This is the correct, standard pattern for Redis;
> just don't claim "transactional exactly-once into Redis," because it isn't.

---

## 2. What the checkpoint actually stores

Under `checkpointLocation` Spark maintains four things. All four are what make
recovery deterministic:

```
checkpoints/surge_redis/
├── offsets/        # write-ahead log: which Kafka offsets belong to each batch
├── commits/        # which batches have fully completed
├── sources/        # source metadata
└── state/          # the windowed aggregation state (per-key running counts)
```

Recovery sequence on restart:

1. Spark reads `offsets/` and `commits/`. The **last offset range is written to
   the WAL *before* a batch runs**; the matching `commits/` entry is written
   *after* it finishes.
2. If `offsets/batch_N` exists but `commits/batch_N` does **not**, batch *N* was
   in flight when the crash happened. Spark **re-runs batch *N* from the exact
   same offset range** — not from "latest", not from a guess.
3. The aggregation `state/` is reloaded so the in-progress 30-second windows
   resume with their accumulated counts intact. We do **not** lose the partial
   window.

This is why a worker crash does not skip data (offsets are replayed) and does not
double-count *within Spark* (state is restored, not re-accumulated from zero).

---

## 3. Why a re-run doesn't duplicate data

The dangerous case is: batch *N* partially wrote results, the worker died, batch
*N* re-runs. Two independent defenses prevent duplication:

**(a) Deterministic recomputation.** The re-run reads the *same* Kafka offsets and
applies the *same* aggregation, so it produces *byte-identical* per-zone surge
rows. There is no randomness in the transform.

**(b) Idempotent sink keys.** Each row writes `surge:zone:{zone_id}`. Re-writing
the same window's value for a zone is a no-op overwrite. The Redis state after the
re-run is identical to what a single clean run would have produced.

Additionally, the generator itself injects duplicate *events* (Sprint 1, ~2%).
Those are removed upstream by **`dropDuplicatesWithinWatermark(["event_id"])`**
*before* the aggregation, so even at-least-once *delivery from the broker* cannot
inflate demand/supply counts. (Note: Spark forbids exact `countDistinct` inside a
streaming aggregation; physically dropping duplicates is the exact, supported
equivalent, and its dedup state is bounded by the 1-minute watermark.)

```
duplicate event delivery ─┐
re-played Kafka offsets  ─┼─► dropDuplicatesWithinWatermark(event_id) ─► same counts
                          │
re-executed foreachBatch ─┴─► HSET overwrite (idempotent) ─► same Redis state
```

---

## 4. Sink-level safeguards (Redis)

`redis_sink.write_batch()` adds belt-and-suspenders protection:

- **Overwrite, don't append:** `HSET surge:zone:{id}` replaces the hash. Replays
  converge to the same value.
- **Monotonic window guard:** before writing, it compares the incoming
  `window_end_ms` against the stored one and **skips stale/re-ordered batches**,
  so a delayed replay can never regress a zone to an older window.
- **TTL:** keys expire (`SURGE_TTL_SECONDS`, default 60s) so a zone that stops
  reporting disappears rather than serving a stale multiplier forever.
- **Pipelined writes:** per-zone `HSET`+`EXPIRE`+`ZADD`+`PUBLISH` go in one
  pipeline to minimize partial-write windows.

One honest caveat: the multi-key pipeline is **not** a Redis transaction
(`MULTI/EXEC`). A crash *between* pipeline flushes for different zones could leave
zone A on window N+1 while zone B is still on N for a few hundred ms. The next
batch self-heals it. If we ever need cross-zone atomicity we'd wrap each batch in
`MULTI/EXEC` or a Lua script — noted as a possible hardening, not required for
surge pricing where per-zone freshness is what matters.

---

## 5. Failure scenarios walked through

| Failure | What happens | Data loss? | Duplicates? |
|---------|--------------|-----------|-------------|
| **Worker crashes mid-batch** | Master reassigns tasks; in-flight batch re-runs from WAL offsets; state restored | No | No (deterministic + idempotent) |
| **Worker dies permanently** | Master schedules on remaining workers; same recovery | No | No |
| **Driver (spark-master) crashes** | Restart the submit; Spark reads checkpoint, resumes at last uncommitted batch | No | No |
| **Redpanda restarts** | `failOnDataLoss=false`; offsets durable on disk; consumer resumes | No | No (unless retention already purged the data) |
| **Redis restarts** | AOF persistence (`--appendonly yes`) replays; exporter/API reconnect; next batch repopulates within one trigger | Brief staleness only | No |
| **Checkpoint dir lost** | **This is the one that hurts** — no offsets/state to recover from; stream restarts at `startingOffsets`. Treat the checkpoint dir as critical state; back it up / put it on resilient storage in prod. | Possible | Possible |

---

## 6. Stress-test procedure (Sprint 3 acceptance)

Run this to *prove* the recovery claim rather than assert it:

```bash
make up                       # full stack incl. monitoring
make generate &               # firehose
SINK=both make stream-redis   # job writing to Redis + console

# In another terminal, watch the live state:
watch -n2 'docker compose exec -T redis redis-cli HGETALL surge:zone:Z04'

# 1) Kill a worker mid-stream
make kill-worker              # docker compose kill spark-worker

# 2) Observe: master logs reassign; surge values keep advancing after a blip.
docker compose up -d spark-worker   # bring it back

# 3) Verify no gap and no double-count:
#    - Spark UI (http://localhost:8081) shows the batch re-run, then commit.
#    - window_end timestamps in Redis advance monotonically (never repeat/regress).
#    - demand/supply counts match a clean control run for the same window.
```

**Pass criteria**

1. After the kill, processing resumes from the **last uncommitted batch** (check
   `commits/` vs `offsets/` in the checkpoint dir; exactly one uncommitted batch
   at crash time).
2. No `window_end` in Redis ever regresses or repeats with a *different* value.
3. Total distinct `event_id`s processed across the run equals the generator's
   emitted count minus injected-duplicate collapses — i.e. **no inflation**.

---

## 7. Review findings & recommendations

**Solid:**
- Checkpoint on shared bind mount, readable by master and worker. ✅
- Replayable source + deterministic transform + idempotent sink — the canonical
  exactly-once recipe. ✅
- `dropDuplicatesWithinWatermark(["event_id"])` neutralizes both broker-level and replay duplicates (exact; watermark-bounded state). ✅
- Monotonic window guard + TTL on the Redis side. ✅

**Action items before calling it "unbreakable":**
1. **Protect the checkpoint directory.** It is the single point whose loss breaks
   exactly-once. In prod, put it on replicated/durable storage (HDFS/S3/EBS) and
   snapshot it. (Local bind mount is fine for this review environment.)
2. **Separate checkpoints per query/version.** Already done (`surge_console` vs
   `surge_redis`). Never reuse a checkpoint across an incompatible job change —
   document this so a future schema edit doesn't silently fail to start.
3. **Watermark vs. completeness trade-off.** 1-minute watermark drops events later
   than that. Confirm with product that 60s late data is acceptable to discard;
   if not, widen the watermark (costs more state memory).
4. **Consider `MULTI/EXEC` per batch** only if cross-zone atomicity becomes a
   requirement; not needed today.
5. **Monitor the freshness gauge.** `surge_last_update_age_seconds` is the
   canary — alert if it exceeds ~3× the trigger interval; that's how a silent
   stall (or lost checkpoint) shows up operationally.

**Bottom line:** the design recovers from worker and driver crashes without data
loss or duplication. The only true single point of failure for the exactly-once
guarantee is the checkpoint directory itself — treat it as production-critical
state and the system holds up.
