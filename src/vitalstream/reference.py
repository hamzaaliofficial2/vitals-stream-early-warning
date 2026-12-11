"""Batch reference: the outputs a perfect pipeline would produce.

Feeds each patient's clean readings, in event-time order, through the same ``PatientState`` the
stream uses. The stream's alerts are then judged against these.
"""

from __future__ import annotations

import pandas as pd

from .news2 import PatientState


def run(events: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """``events``: event_id, patient_id, param, value, event_time. Returns scores, alerts, quarantine."""
    rows: list[dict] = []
    ev = events.sort_values(["patient_id", "event_time"], kind="stable")
    for pid, g in ev.groupby("patient_id", sort=False):
        st = PatientState(str(pid))
        for t, m in g.groupby("event_time", sort=True):
            rows.extend(st.apply_group(int(t), list(zip(m["event_id"], m["param"], m["value"].astype(float), strict=True))))
    out = pd.DataFrame(rows)
    return {k: out[out["kind"] == k].dropna(axis=1, how="all").reset_index(drop=True)
            for k in ("score", "alert", "quarantine")}


def match_alerts(truth: pd.DataFrame, got: pd.DataFrame, tolerance_min: int = 60) -> dict:
    """Pair each reference alert with a streamed alert for the same patient and level.

    A streamed alert matches if it opened within ``tolerance_min`` of the reference episode
    start (either side). Reports recall, precision, duplicates and how much later than the
    reference the stream fired.
    """
    dup = int(got.duplicated("alert_id").sum())
    g = got.drop_duplicates("alert_id")
    m = truth.merge(g, on=["patient_id", "level"], suffixes=("_ref", "_stream"))
    m = m[(m["event_time_stream"] - m["event_time_ref"]).abs() <= tolerance_min]
    m = m.assign(gap=(m["event_time_stream"] - m["event_time_ref"]).abs()).sort_values("gap")
    m = m.drop_duplicates("alert_id_ref").drop_duplicates("alert_id_stream")
    exact = int((m["alert_id_ref"] == m["alert_id_stream"]).sum())
    shift = (m["event_time_stream"] - m["event_time_ref"])
    return {"reference_alerts": len(truth), "stream_alerts": len(g), "duplicate_deliveries": dup,
            "matched": len(m), "identical_id": exact,
            "recall": round(len(m) / max(len(truth), 1), 4), "precision": round(len(m) / max(len(g), 1), 4),
            "missed": len(truth) - len(m), "spurious": len(g) - len(m),
            "onset_shift_min_mean": round(float(shift.mean()), 2) if len(m) else None}
