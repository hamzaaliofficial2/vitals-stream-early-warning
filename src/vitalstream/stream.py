"""Spark Structured Streaming job: Kafka -> dedupe -> per-patient NEWS2 state -> Postgres.

    vitals.raw (Kafka) -> parse JSON -> event-time watermark -> dropDuplicatesWithinWatermark(event_id)
      -> groupBy(patient).applyInPandasWithState(PatientState) -> foreachBatch(Postgres sink)

* The watermark bounds both state stores (dedupe ids, patient state) and decides which late
  readings are still accepted: a reading older than (max event time seen - watermark) is dropped.
* Inside a micro-batch, each patient's readings are applied in event-time order, so lateness
  within a batch costs nothing; lateness across batches is handled by the state's
  "newer reading wins" rule.
* Patient state expires 12 h (event time) after the last reading: discharge without a message.
* The sink is fenced by batch id (``sink.py``); with ``crash_after_batch`` the job is killed once
  right after a committed batch and restarted from its checkpoint.
"""

from __future__ import annotations

import json
import shutil
import time
import uuid
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

from .kafka_io import BOOTSTRAP, TOPIC
from .news2 import PatientState
from .sink import DSN, Crash, make_writer

OUT_COLS = ["kind", "patient_id", "event_time", "score", "n_fresh", "sufficient", "components", "level", "alert_id",
            "event_id", "param", "value", "reason"]
OUT_SCHEMA = ("kind string, patient_id string, event_time long, score int, n_fresh int, sufficient boolean, "
              "components string, level string, alert_id string, event_id string, param string, value double, "
              "reason string")
EVENT_SCHEMA = ("event_id string, patient_id string, device_id string, param string, value double, "
                "event_time long, arrival_time double")
STATE_TTL_MIN = 720


@dataclass
class StreamConfig:
    watermark_min: int = 60
    max_offsets_per_trigger: int = 50_000
    sink_mode: str = "exactly_once"           # or "naive"
    crash_after_batch: int | None = None
    checkpoint: str = "data/checkpoints/vitals"
    query_name: str = "vitals_news2"
    shuffle_partitions: int = 6
    reset_checkpoint: bool = True
    topic: str = TOPIC


def spark_session(app: str = "vitalstream", cores: int = 6):
    import os
    import sys

    import pyspark
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)        # workers must match the driver
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    return (SparkSession.builder.master(f"local[{cores}]").appName(app)
            .config("spark.jars.packages", pkg)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.streaming.numRecentProgressUpdates", "10000")
            .config("spark.sql.shuffle.partitions", str(cores))
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.memory", "4g")
            .getOrCreate())


def _quiet(spark):
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _update_state(key: tuple, batches: Iterator[pd.DataFrame], state) -> Iterator[pd.DataFrame]:
    (pid,) = key
    if state.hasTimedOut:
        state.remove()
        return
    st = PatientState.from_json(state.get[0]) if state.exists else PatientState(str(pid))
    pdf = pd.concat(list(batches))
    rows: list[dict] = []
    for t, m in pdf.groupby("event_time", sort=True):   # this patient's readings in this batch, by minute
        vals = [None if pd.isna(v) else float(v) for v in m["value"]]
        rows.extend(st.apply_group(int(t), list(zip(m["event_id"], m["param"], vals, strict=True))))
    state.update((st.to_json(),))
    # expire 12 h after the patient's last reading, but never before the current watermark
    state.setTimeoutTimestamp(max((st.clock + STATE_TTL_MIN) * 60_000, state.getCurrentWatermarkMs() + 60_000))
    if rows:
        yield pd.DataFrame(rows).reindex(columns=OUT_COLS)


def build_query(spark, cfg: StreamConfig, writer, bootstrap: str = BOOTSTRAP, topic: str = TOPIC):
    from pyspark.sql import functions as F
    from pyspark.sql.streaming.state import GroupStateTimeout

    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("subscribe", topic)
           .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger).load())
    ev = (raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
          .withColumn("ts", F.timestamp_seconds(F.col("event_time") * 60))
          .withWatermark("ts", f"{cfg.watermark_min} minutes")
          .dropDuplicatesWithinWatermark(["event_id"]))
    out = ev.groupBy("patient_id").applyInPandasWithState(
        _update_state, OUT_SCHEMA, "state string", "append", GroupStateTimeout.EventTimeTimeout)
    return (out.writeStream.queryName(cfg.query_name).option("checkpointLocation", cfg.checkpoint)
            .foreachBatch(lambda df, bid: writer(df.toPandas(), bid)).trigger(availableNow=True))


def run(cfg: StreamConfig, spark=None, dsn: str = DSN) -> dict:
    """Process everything in the topic (availableNow), restarting from checkpoint after a crash."""
    spark = _quiet(spark or spark_session())
    fence = Path(f"{cfg.checkpoint}.fence")
    if cfg.reset_checkpoint:
        shutil.rmtree(cfg.checkpoint, ignore_errors=True)
        fence.unlink(missing_ok=True)
    # Batch ids restart at 0 with a new checkpoint, so the fence key must name the checkpoint too;
    # otherwise a fresh run would "skip" batches that a previous run happened to number the same.
    if not fence.exists():
        fence.parent.mkdir(parents=True, exist_ok=True)
        fence.write_text(f"{cfg.query_name}:{uuid.uuid4().hex[:12]}")
    fence_id = fence.read_text()
    marker = Path(cfg.checkpoint).parent / f"{cfg.query_name}.crashed"
    marker.unlink(missing_ok=True)
    writer = make_writer(fence_id, cfg.sink_mode, cfg.crash_after_batch, marker, dsn)
    progress, restarts, t0 = [], 0, time.perf_counter()
    while True:
        q = build_query(spark, cfg, writer, topic=cfg.topic).start()
        try:
            q.awaitTermination()
            progress += [json.loads(p.json) for p in q.recentProgress]
            break
        except Exception as exc:  # StreamingQueryException wrapping the injected Crash
            progress += [json.loads(p.json) for p in q.recentProgress]
            if Crash.__name__ not in str(exc) or restarts >= 3:
                raise
            restarts += 1
    secs = time.perf_counter() - t0
    rows_in = sum(p["numInputRows"] for p in progress)
    ops = [op for p in progress for op in p.get("stateOperators", [])]
    dropped = {}
    for op in ops:
        dropped[op["operatorName"]] = dropped.get(op["operatorName"], 0) + op.get("numRowsDroppedByWatermark", 0)
    last_ops = progress[-1].get("stateOperators", []) if progress else []
    peak_state = {}
    for p in progress:
        for op in p.get("stateOperators", []):
            peak_state[op["operatorName"]] = max(peak_state.get(op["operatorName"], 0), op.get("numRowsTotal", 0))
    return {"config": asdict(cfg), "fence_id": fence_id, "seconds": round(secs, 1), "batches": len(progress), "restarts": restarts,
            "input_rows": rows_in, "rows_per_sec": round(rows_in / secs) if secs else None,
            "dropped_by_watermark": dropped, "peak_state_rows": peak_state,
            "final_state_rows": {op["operatorName"]: op.get("numRowsTotal", 0) for op in last_ops}}
