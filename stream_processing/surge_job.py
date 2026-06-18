"""Sprint 2 — PySpark Structured Streaming: the surge-pricing brain.

Reads both raw topics from Redpanda, defensively parses the messy JSON, applies a
1-minute watermark on **event time**, buckets into **30-second tumbling windows**,
and computes a per-zone supply-to-demand ratio and surge multiplier. Output goes
to the console (Sprint 2). Sprint 3 swaps the sink for Redis.

Why one stream, one aggregation
-------------------------------
Both event kinds carry ``event_type``, ``zone_id`` and ``event_ts_ms``. Rather
than a stateful stream-stream join (two watermarks, harder to reason about), we
subscribe to both topics in a single source and compute conditional counts in one
``groupBy(window, zone)``. Demand and supply land in the same row, so the ratio is
a plain column expression — fewer moving parts, exactly-once friendly.

Run via spark-submit (see submit_surge_job.sh) — needs the Kafka SQL connector.
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

# --------------------------------------------------------------------------
# Config (env-overridable; defaults target the in-network Redpanda listener)
# --------------------------------------------------------------------------
BROKERS = os.getenv("REDPANDA_BROKERS", "redpanda:9092")
RIDER_TOPIC = os.getenv("RIDER_TOPIC", "rider_requests")
DRIVER_TOPIC = os.getenv("DRIVER_TOPIC", "driver_pings")
SINK = os.getenv("SINK", "console").lower()            # console | redis | both
CHECKPOINT_DIR = os.getenv(
    "CHECKPOINT_DIR",
    "/opt/checkpoints/surge_redis" if SINK != "console" else "/opt/checkpoints/surge_console",
)
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")

WATERMARK = os.getenv("WATERMARK", "1 minute")          # late-data tolerance
WINDOW_SIZE = os.getenv("WINDOW_SIZE", "30 seconds")    # tumbling window
SURGE_FLOOR = float(os.getenv("SURGE_FLOOR", "1.0"))
SURGE_CAP = float(os.getenv("SURGE_CAP", "5.0"))

# Only these statuses count toward live demand / supply.
DEMAND_STATUSES = ("requested", "searching")            # 'cancelled' excluded
SUPPLY_STATUSES = ("available",)                         # en_route/occupied excluded

# --------------------------------------------------------------------------
# Schema — tolerant by design. Missing keys parse as null (the generator drops
# fields on purpose); from_json yields an all-null struct for malformed bytes,
# which we filter out downstream. We never assume a complete record.
# --------------------------------------------------------------------------
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("rider_id", StringType()),
    StructField("driver_id", StringType()),
    StructField("zone_id", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("status", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("event_ts_ms", LongType()),
    StructField("ingest_ts_ms", LongType()),
])


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("surge-pricing-engine")
        # Shuffle partitions: keep small for a local single-worker cluster.
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.streaming.metricsEnabled", "true")
        .getOrCreate()
    )


def read_raw(spark: SparkSession) -> DataFrame:
    """Subscribe to both topics as one stream."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("subscribe", f"{RIDER_TOPIC},{DRIVER_TOPIC}")
        .option("startingOffsets", STARTING_OFFSETS)
        # Don't kill the query if a topic is recreated during a stress test.
        .option("failOnDataLoss", "false")
        .load()
    )


def parse(raw: DataFrame) -> DataFrame:
    """Bytes -> typed columns, dropping anything we can't trust.

    Filters applied (mirrors the documented edge cases in the README):
      * malformed JSON      -> from_json => null struct        => dropped
      * missing event time  -> event_ts_ms null                => dropped
      * GPS dropout         -> zone_id null                    => dropped
    """
    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
    )
    return (
        parsed
        .where(F.col("event_type").isNotNull())
        .where(F.col("event_ts_ms").isNotNull())
        .where(F.col("zone_id").isNotNull())
        # event_ts_ms (epoch millis) -> proper timestamp for windowing.
        .withColumn("event_time", (F.col("event_ts_ms") / 1000).cast("timestamp"))
        # Defensive default for dropped status fields.
        .withColumn("status", F.coalesce(F.col("status"), F.lit("unknown")))
    )


def compute_surge(parsed: DataFrame) -> DataFrame:
    """Watermarked, windowed supply/demand ratio + surge multiplier per zone.

    Demand = active rider requests in the window.
    Supply = available driver pings in the window.

    De-duplication note: Spark Structured Streaming does **not** allow exact
    ``countDistinct`` in a streaming aggregation. Instead we drop duplicate
    ``event_id``s *up front* with ``dropDuplicatesWithinWatermark`` (exact, with
    state bounded by the watermark) so the injected DUPLICATES from Sprint 1 are
    physically removed before counting. The aggregation is then a plain
    conditional ``sum`` — exact, not approximate.
    """
    demand_flag = F.col("event_type") == "rider_request"
    supply_flag = F.col("event_type") == "driver_ping"

    demand_one = F.when(
        demand_flag & F.col("status").isin(*DEMAND_STATUSES), F.lit(1)
    ).otherwise(F.lit(0))
    supply_one = F.when(
        supply_flag & F.col("status").isin(*SUPPLY_STATUSES), F.lit(1)
    ).otherwise(F.lit(0))

    agg = (
        parsed
        .withWatermark("event_time", WATERMARK)
        # Exact dedup on event_id within the watermark window (bounded state).
        # Must come after withWatermark and before the windowed aggregation.
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(
            F.window(F.col("event_time"), WINDOW_SIZE).alias("w"),
            F.col("zone_id"),
        )
        .agg(
            F.sum(demand_one).alias("demand"),
            F.sum(supply_one).alias("supply"),
        )
    )

    # supply_demand_ratio = supply / demand  (>=1 means healthy supply).
    # surge scales inversely with supply: scarce drivers -> higher multiplier.
    eff_supply = F.greatest(F.col("supply"), F.lit(1))
    raw_surge = F.col("demand") / eff_supply
    surge = F.round(
        F.least(F.greatest(raw_surge, F.lit(SURGE_FLOOR)), F.lit(SURGE_CAP)), 2
    )

    return (
        agg
        .withColumn(
            "supply_demand_ratio",
            F.round(F.col("supply") / F.greatest(F.col("demand"), F.lit(1)), 3),
        )
        .withColumn("surge_multiplier", surge)
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "zone_id", "demand", "supply",
            "supply_demand_ratio", "surge_multiplier",
        )
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel(os.getenv("LOG_LEVEL", "WARN"))

    surge = compute_surge(parse(read_raw(spark)))

    writer = (
        surge.writeStream
        .outputMode("update")          # emit windows as they update
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
    )

    if SINK == "console":
        query = (
            writer.format("console")
            .option("truncate", "false")
            .option("numRows", "50")
            .start()
        )
    else:
        # redis (and 'both' -> redis + console print inside the sink)
        from redis_sink import make_foreach_batch  # local module on /opt/jobs

        sink = make_foreach_batch()
        if SINK == "both":
            def _combined(batch_df, batch_id):
                batch_df.show(50, truncate=False)
                sink(batch_df, batch_id)
            query = writer.foreachBatch(_combined).start()
        else:
            query = writer.foreachBatch(sink).start()

    print(f"[surge] streaming | sink={SINK} brokers={BROKERS} "
          f"window={WINDOW_SIZE} watermark={WATERMARK} checkpoint={CHECKPOINT_DIR}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
