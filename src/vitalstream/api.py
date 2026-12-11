"""Alert service over the stream's Postgres store: the screen a rapid-response nurse would use.

GET  /alerts                 open alerts, newest first (filter by level)
POST /alerts/{id}/ack        acknowledge (idempotent: a second ack returns the first one)
GET  /patients/{id}/news2    score timeline with per-parameter points and data completeness
GET  /pipeline               last committed micro-batches: is the stream alive and how far behind
"""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Query
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from .sink import DSN

app = FastAPI(title="vitals stream early warning", version="0.1.0")


def _q(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    try:
        with psycopg.connect(DSN, row_factory=dict_row) as c:
            return c.execute(sql, params).fetchall()
    except psycopg.OperationalError as exc:
        raise HTTPException(503, f"alert store unavailable: {exc.__class__.__name__}") from exc


class Ack(BaseModel):
    by: str = Field(min_length=1, max_length=64)


@app.get("/healthz")
def healthz() -> dict:
    _q("SELECT 1")
    return {"status": "ok"}


@app.get("/alerts")
def alerts(level: str | None = Query(None, pattern="^(urgent|emergency)$"), limit: int = Query(50, ge=1, le=500)) -> dict:
    rows = _q("SELECT alert_id, patient_id, level, event_time, score, components, emitted_at FROM alerts "
              "WHERE status = 'open' AND (%s::text IS NULL OR level = %s) ORDER BY event_time DESC LIMIT %s",
              (level, level, limit))
    return {"count": len(rows), "alerts": rows}


@app.post("/alerts/{alert_id}/ack")
def ack(alert_id: str, body: Ack) -> dict:
    rows = _q("UPDATE alerts SET status = 'acknowledged', acked_by = %s, acked_at = now() "
              "WHERE alert_id = %s AND status = 'open' RETURNING alert_id, acked_by, acked_at", (body.by, alert_id))
    if rows:
        return {"acknowledged": True, **rows[0]}
    prior = _q("SELECT alert_id, acked_by, acked_at FROM alerts WHERE alert_id = %s", (alert_id,))
    if not prior:
        raise HTTPException(404, "no such alert")
    return {"acknowledged": False, "already": prior[0]}


@app.get("/patients/{patient_id}/news2")
def timeline(patient_id: str, limit: int = Query(200, ge=1, le=5000)) -> dict:
    rows = _q("SELECT event_time, score, n_fresh, sufficient, components FROM news2_scores "
              "WHERE patient_id = %s ORDER BY event_time DESC LIMIT %s", (patient_id, limit))
    if not rows:
        raise HTTPException(404, "no scores for this patient")
    al = _q("SELECT alert_id, level, event_time, status FROM alerts WHERE patient_id = %s ORDER BY event_time", (patient_id,))
    return {"patient_id": patient_id, "latest": rows[0], "scores": rows[::-1], "alerts": al}


@app.get("/pipeline")
def pipeline(limit: int = Query(10, ge=1, le=100)) -> dict:
    rows = _q("SELECT query_name, batch_id, rows_written, committed_at FROM stream_batches "
              "ORDER BY committed_at DESC LIMIT %s", (limit,))
    lag = _q("SELECT extract(epoch FROM now() - max(committed_at)) AS seconds_since_last_commit FROM stream_batches")
    return {"recent_batches": rows, **(lag[0] if lag else {})}
