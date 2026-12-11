"""Real ICU vital signs (PhysioNet/CinC 2012) replayed as bedside device events, with faults.

Each of the 12,000 stays is placed on a shared clock (admissions spread over 60 days), so the
stream interleaves ~400 concurrent patients like a hospital network. Every observation of a vital
sign becomes one event from a device: the monitor (HR, RR, SpO2, SBP), a thermometer, the
ventilator (FiO2) or the nurse's chart (GCS).

Faults are injected with a seeded RNG and labelled, so every one can be traced in the results:
* network jitter on every event (seconds);
* device buffering: a device goes offline for 30-180 min and flushes its readings on reconnect
  (late, out-of-order events);
* duplicates: the device or gateway re-sends an event (same event id) after a retry;
* artefacts: probe off / lead off readings (HR 0, SpO2 30) replace the real value;
* gaps: a device's readings for 1-4 h are lost entirely.

The *clean* table keeps every original reading in event-time order with no faults: the batch
reference scores it. The *stream* table is what the devices actually sent, in arrival order.
Times are integer minutes on the shared clock (arrival times are float minutes).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

SOURCE = {"HR": "hr", "RespRate": "resp_rate", "SaO2": "spo2", "SysABP": "sbp", "NISysABP": "sbp",
          "Temp": "temp", "GCS": "gcs", "FiO2": "fio2"}
DEVICE = {"hr": "monitor", "resp_rate": "monitor", "spo2": "monitor", "sbp": "monitor", "temp": "thermo",
          "gcs": "chart", "fio2": "vent"}
BLOCK = 360  # fault draws are per device per 6-hour block


@dataclass
class Faults:
    jitter_mean_min: float = 0.2
    p_buffer: float = 0.03
    buffer_min: tuple[int, int] = (30, 180)
    p_duplicate: float = 0.02
    p_artefact: float = 0.003
    p_gap: float = 0.01
    gap_min: tuple[int, int] = (60, 240)
    seed: int = 7


def load_clean(raw_dir: str | Path, sets: tuple[str, ...] = ("a", "b", "c"), days: int = 60, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    frames = []
    for s in sets:
        for f in sorted(Path(raw_dir, f"set-{s}").glob("*.txt")):
            d = pd.read_csv(f)
            d = d[d["Parameter"].isin(SOURCE)]
            if d.empty:
                continue
            hh, mm = d["Time"].str.split(":", expand=True).astype(int).T.to_numpy()
            frames.append(pd.DataFrame({"patient_id": f.stem, "src": d["Parameter"].to_numpy(),
                                        "param": d["Parameter"].map(SOURCE).to_numpy(),
                                        "value": d["Value"].astype(float).to_numpy(), "minute": hh * 60 + mm}))
    ev = pd.concat(frames, ignore_index=True)
    # SBP: prefer the invasive (arterial line) reading when both were charted in the same minute
    inv = ev.loc[ev["src"] == "SysABP", ["patient_id", "minute"]].drop_duplicates().assign(_inv=True)
    ev = ev.merge(inv, on=["patient_id", "minute"], how="left")
    ev = ev[~((ev["src"] == "NISysABP") & ev["_inv"].fillna(False).astype(bool))].drop(columns=["_inv", "src"])
    pts = ev["patient_id"].unique()
    admit = dict(zip(pts, rng.integers(0, days * 1440, len(pts)), strict=True))
    ev["event_time"] = ev["patient_id"].map(admit) + ev["minute"]
    ev["device_id"] = ev["patient_id"] + "-" + ev["param"].map(DEVICE)
    ev = ev.sort_values(["event_time", "patient_id", "param"], kind="stable").reset_index(drop=True)
    # zero-padded so string order == sequence order everywhere (Spark, pandas, Postgres)
    ev["event_id"] = ev["patient_id"] + "-" + ev.groupby("patient_id").cumcount().astype(str).str.zfill(5)
    return ev[["event_id", "patient_id", "device_id", "param", "value", "event_time"]]


def inject(clean: pd.DataFrame, cfg: Faults | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (stream in arrival order, lost events). Stream column ``fault`` labels each row."""
    cfg = cfg or Faults()
    rng = np.random.default_rng(cfg.seed)
    s = clean.copy()
    s["block"] = s["event_time"] // BLOCK
    dev_blocks = s[["device_id", "block"]].drop_duplicates().reset_index(drop=True)
    n = len(dev_blocks)

    def windows(p: float, lo_hi: tuple[int, int]) -> pd.DataFrame:
        hit = rng.random(n) < p
        w = dev_blocks[hit].copy()
        w["w_start"] = w["block"] * BLOCK + rng.integers(0, BLOCK, hit.sum())
        w["w_end"] = w["w_start"] + rng.integers(lo_hi[0], lo_hi[1] + 1, hit.sum())
        return w[["device_id", "block", "w_start", "w_end"]]

    def in_window(w: pd.DataFrame) -> pd.Series:
        m = s[["device_id", "block", "event_time"]].reset_index().merge(w, on=["device_id", "block"], how="inner")
        m = m[(m["event_time"] >= m["w_start"]) & (m["event_time"] < m["w_end"])]
        flag = pd.Series(False, index=s.index)
        flag[m["index"].to_numpy()] = True
        ends = pd.Series(np.nan, index=s.index)
        ends[m["index"].to_numpy()] = m["w_end"].to_numpy()
        return flag, ends

    lost, _ = in_window(windows(cfg.p_gap, cfg.gap_min))
    buffered, flush_at = in_window(windows(cfg.p_buffer, cfg.buffer_min))
    s["arrival_time"] = s["event_time"] + rng.exponential(cfg.jitter_mean_min, len(s))
    late = buffered & ~lost
    s.loc[late, "arrival_time"] = flush_at[late] + rng.uniform(0, 5, late.sum())
    s["fault"] = np.where(late, "late", "none")
    art = (rng.random(len(s)) < cfg.p_artefact) & s["param"].isin(["hr", "spo2"]) & ~lost
    s.loc[art & (s["param"] == "hr"), "value"] = 0.0
    s.loc[art & (s["param"] == "spo2"), "value"] = 30.0
    s.loc[art, "fault"] = "artefact"
    gone = s[lost].drop(columns=["block"])
    s = s[~lost]
    dup = s[rng.random(len(s)) < cfg.p_duplicate].copy()
    dup["arrival_time"] = dup["arrival_time"] + rng.uniform(0.1, 2.0, len(dup))
    dup["fault"] = "duplicate"
    out = pd.concat([s, dup]).drop(columns=["block"]).sort_values("arrival_time", kind="stable").reset_index(drop=True)
    return out, gone


def build(raw_dir: str | Path, out_dir: str | Path = "data/feed", sets: tuple[str, ...] = ("a", "b", "c"),
          faults: Faults | None = None) -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    clean = load_clean(raw_dir, sets)
    stream, lost = inject(clean, faults)
    clean.to_parquet(out / "clean.parquet", index=False)
    stream.to_parquet(out / "stream.parquet", index=False)
    lost.to_parquet(out / "lost.parquet", index=False)
    late_by = (stream["arrival_time"] - stream["event_time"])
    return {"patients": int(clean["patient_id"].nunique()), "clean_events": len(clean), "stream_events": len(stream),
            "faults": stream["fault"].value_counts().to_dict(), "lost_events": len(lost),
            "arrival_delay_min": {q: round(float(late_by.quantile(q)), 2) for q in (0.5, 0.99, 0.999)}
            | {"max": round(float(late_by.max()), 1)},
            "span_days": round(float(clean["event_time"].max() - clean["event_time"].min()) / 1440, 1)}
