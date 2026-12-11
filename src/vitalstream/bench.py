"""Benchmark behind the README. Needs Kafka + Postgres (docker compose up -d). Writes reports/bench.json.

1. Feed: what the devices sent vs the clean record (faults by type, arrival delays).
2. Reference alerts:
   * ``truth``     - the clean record, in order (what a perfect pipeline and perfect devices give);
   * ``best_case`` - what the devices actually sent, deduplicated and sorted by event time (the best
                     any pipeline could do with this data: lost readings and artefacts stay lost).
   The gap truth -> best_case is the cost of the devices; best_case -> stream is the cost of the
   pipeline.
3. Watermark sweep: the full stream through Spark at several watermarks: readings dropped as
   late, alert recall/precision against both references, state size, throughput.
4. Exactly-once: kill the job right after a committed micro-batch and restart from checkpoint,
   with the naive sink and the fenced/idempotent sink; then replay the whole topic from a fresh
   checkpoint into the same database.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pandas as pd
import psycopg

from . import reference
from .kafka_io import produce, recreate_topic
from .sink import DSN, reset
from .stream import StreamConfig, run, spark_session

WATERMARKS = (0, 15, 60, 240)
CRASH_BATCH = 20


def _alerts(table: str = "alerts", dsn: str = DSN) -> pd.DataFrame:
    cols = ["alert_id", "patient_id", "level", "event_time", "batch_id"]
    with psycopg.connect(dsn) as c:
        return pd.DataFrame(c.execute(f"SELECT {', '.join(cols)} FROM {table}").fetchall(), columns=cols)


def _count(sql: str, dsn: str = DSN) -> int:
    with psycopg.connect(dsn) as c:
        return int(c.execute(sql).fetchone()[0])


def _alert_delay(alerts: pd.DataFrame, stream: pd.DataFrame) -> dict:
    """Minutes from the triggering reading's event time to its arrival (when the alert could fire)."""
    trig = stream.groupby(["patient_id", "event_time"])["arrival_time"].min().rename("arrival").reset_index()
    m = alerts.merge(trig, on=["patient_id", "event_time"], how="left")
    d = (m["arrival"] - m["event_time"]).dropna()
    return {"median": round(float(d.median()), 2), "p99": round(float(d.quantile(0.99)), 1),
            "share_over_15min": round(float((d > 15).mean()), 4)}


def main(out: str = "reports/bench.json", feed_dir: str = "data/feed", produce_topic: bool = True) -> dict:
    t0 = time.perf_counter()
    clean = pd.read_parquet(Path(feed_dir, "clean.parquet"))
    stream = pd.read_parquet(Path(feed_dir, "stream.parquet"))
    lost = pd.read_parquet(Path(feed_dir, "lost.parquet"))
    report: dict = {"feed": {
        "patients": int(clean["patient_id"].nunique()), "clean_readings": len(clean), "sent_events": len(stream),
        "faults": stream["fault"].value_counts().to_dict(), "lost_readings": len(lost),
        "arrival_delay_min": {"p50": round(float((stream.arrival_time - stream.event_time).median()), 2),
                              "p99": round(float((stream.arrival_time - stream.event_time).quantile(0.99)), 2),
                              "max": round(float((stream.arrival_time - stream.event_time).max()), 1)}}}

    ref = reference.run(clean)
    best = reference.run(stream.drop_duplicates("event_id").sort_values("event_time", kind="stable"))
    truth, best_alerts = ref["alert"], best["alert"]
    report["reference"] = {
        "truth_alerts": len(truth), "truth_alerts_by_level": truth["level"].value_counts().to_dict(),
        "patients_with_urgent_alert": int(truth.loc[truth.level == "urgent", "patient_id"].nunique()),
        "scores_insufficient_share": round(1 - float(ref["score"]["sufficient"].mean()), 4),
        "quarantined_in_source": len(ref["quarantine"]),
        "best_case_vs_truth": reference.match_alerts(truth, best_alerts),
    }

    if produce_topic:
        recreate_topic()
        report["producer"] = produce(stream)
    spark = spark_session()

    sweep = []
    for wm in WATERMARKS:
        reset()
        r = run(StreamConfig(watermark_min=wm, checkpoint=f"data/checkpoints/wm{wm}"), spark)
        got = _alerts()
        sweep.append({"watermark_min": wm, "seconds": r["seconds"], "rows_per_sec": r["rows_per_sec"],
                      "batches": r["batches"], "late_readings_dropped": sum(r["dropped_by_watermark"].values()),
                      "peak_state_rows": r["peak_state_rows"],
                      "vs_truth": reference.match_alerts(truth, got),
                      "vs_best_case": reference.match_alerts(best_alerts, got),
                      "alert_delay_min": _alert_delay(got, stream),
                      "quarantined": _count("SELECT count(*) FROM quarantine")})
    report["watermark_sweep"] = sweep

    eo = {}
    for mode in ("naive", "exactly_once"):
        reset()
        r = run(StreamConfig(watermark_min=60, sink_mode=mode, crash_after_batch=CRASH_BATCH,
                             checkpoint=f"data/checkpoints/crash_{mode}"), spark)
        table = "alerts_naive" if mode == "naive" else "alerts"
        got = _alerts(table)
        in_crashed = int((got["batch_id"] == CRASH_BATCH).sum())
        eo[mode] = {"restarts": r["restarts"], "alert_rows": len(got), "distinct_alerts": int(got["alert_id"].nunique()),
                    "duplicate_alert_rows": len(got) - int(got["alert_id"].nunique()),
                    "rows_from_crashed_batch": in_crashed,
                    "fenced_batches": _count("SELECT count(*) FROM stream_batches") if mode == "exactly_once" else None}
    before = _count("SELECT count(*) FROM alerts")
    r = run(StreamConfig(watermark_min=60, checkpoint="data/checkpoints/replay"), spark)   # fresh checkpoint
    eo["full_replay_new_checkpoint"] = {"alerts_before": before, "alerts_after": _count("SELECT count(*) FROM alerts"),
                                        "fence_id": r["fence_id"]}
    report["exactly_once"] = eo
    report["bench_seconds"] = round(time.perf_counter() - t0, 1)
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(report, indent=2, default=str))
    return report
