"""Postgres sink for Spark's foreachBatch: exactly-once by batch fencing plus idempotent keys.

Spark's checkpoint guarantees each micro-batch is *processed* until it succeeds, which means a
batch can be *delivered* twice: if the job dies after the sink committed but before Spark wrote
its commit log, the batch replays on restart. Two defences, both in one transaction:

1. fencing - (query_name, batch_id) is inserted with the rows; a replayed batch finds it and is
   skipped;
2. idempotent keys - alerts carry a deterministic id and are inserted ON CONFLICT DO NOTHING, so
   even a re-run from a fresh checkpoint (new batch ids) cannot page a nurse twice.

``mode="naive"`` writes plain INSERTs with neither defence, for comparison.
"""

from __future__ import annotations

import io
import os
from pathlib import Path

import pandas as pd
import psycopg

DSN = os.environ.get("VITALS_PG", "postgresql://vitals:vitals@localhost:5447/vitals")
SCHEMA = Path(__file__).resolve().parents[2] / "sql" / "schema.sql"


def reset(dsn: str = DSN) -> None:
    with psycopg.connect(dsn) as c:
        c.execute("DROP TABLE IF EXISTS news2_scores, alerts, alerts_naive, quarantine, stream_batches")
        c.execute(SCHEMA.read_text())


def _copy_upsert(cur: psycopg.Cursor, table: str, df: pd.DataFrame, cols: list[str], key: str) -> int:
    if df.empty:
        return 0
    cur.execute(f"CREATE TEMP TABLE IF NOT EXISTS stage_{table} (LIKE {table} INCLUDING DEFAULTS) ON COMMIT DELETE ROWS")
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False)
    buf.seek(0)
    with cur.copy(f"COPY stage_{table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv)") as cp:
        cp.write(buf.read())
    cur.execute(f"INSERT INTO {table} ({', '.join(cols)}) SELECT {', '.join(cols)} FROM stage_{table} "
                f"ON CONFLICT ({key}) DO NOTHING")
    return cur.rowcount


class Crash(RuntimeError):
    """Raised on purpose after a committed batch, to test recovery."""


def make_writer(query_name: str, mode: str = "exactly_once", crash_after_batch: int | None = None,
                crash_marker: str | Path | None = None, dsn: str = DSN):
    """Return a foreachBatch function. Crash injection fires once (a marker file records it)."""

    def write(pdf: pd.DataFrame, batch_id: int) -> dict:
        written = {"scores": 0, "alerts": 0, "quarantine": 0, "skipped_replay": False}
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            if mode == "exactly_once":
                cur.execute("SELECT 1 FROM stream_batches WHERE query_name = %s AND batch_id = %s", (query_name, batch_id))
                if cur.fetchone():
                    written["skipped_replay"] = True
                    return written
                sc = pdf[pdf["kind"] == "score"]
                al = pdf[pdf["kind"] == "alert"].assign(batch_id=batch_id)
                qu = pdf[pdf["kind"] == "quarantine"]
                written["scores"] = _copy_upsert(cur, "news2_scores", sc.astype({"score": int, "n_fresh": int}),
                                                 ["patient_id", "event_time", "score", "n_fresh", "sufficient", "components"],
                                                 "patient_id, event_time")
                written["alerts"] = _copy_upsert(cur, "alerts", al.astype({"score": int}),
                                                 ["alert_id", "patient_id", "level", "event_time", "score", "components", "batch_id"],
                                                 "alert_id")
                written["quarantine"] = _copy_upsert(cur, "quarantine", qu,
                                                     ["event_id", "patient_id", "param", "value", "reason", "event_time"], "event_id")
                cur.execute("INSERT INTO stream_batches (query_name, batch_id, rows_written) VALUES (%s, %s, %s)",
                            (query_name, batch_id, sum(v for v in written.values() if isinstance(v, int))))
            else:
                al = pdf[pdf["kind"] == "alert"]
                if not al.empty:
                    cur.executemany("INSERT INTO alerts_naive (alert_id, patient_id, level, event_time, batch_id) "
                                    "VALUES (%s, %s, %s, %s, %s)",
                                    [(r.alert_id, r.patient_id, r.level, int(r.event_time), batch_id) for r in al.itertuples()])
                written["alerts"] = len(al)
            conn.commit()
        if crash_after_batch is not None and batch_id == crash_after_batch and crash_marker is not None:
            marker = Path(crash_marker)
            if not marker.exists():
                marker.write_text(str(batch_id))
                raise Crash(f"injected crash after committing batch {batch_id}")
        return written

    return write
