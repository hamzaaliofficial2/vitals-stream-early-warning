"""NEWS2 scoring and alert episodes as a per-patient state machine.

The same ``PatientState`` runs inside the Spark stream (one instance per patient, serialised into
Spark's GroupState) and in the batch reference (fed clean, ordered data). Any difference between
the two outputs is caused by the stream's faults, not by two implementations drifting apart.

Clinical rules (RCP NEWS2, 2017), with the adaptations this data needs, stated here:
* consciousness from GCS: 15 = alert (0), < 15 = new confusion / CVPU (3);
* supplemental oxygen = FiO2 > 0.21; no FiO2 charted = room air;
* SpO2 scale 1 throughout; SpO2 comes from arterial SaO2 in the source data.

Data rules (the part a naive implementation gets wrong):
* a reading older than its staleness limit is *not* used; it is not carried forward forever and
  it does not silently score 0;
* a score needs at least ``MIN_PARAMS`` fresh parameters; otherwise it is emitted as
  insufficient and cannot raise an alert;
* physiologically impossible values (probe off, lead off, typos) are quarantined, not scored;
* a reading older than the latest one already held for that parameter does not overwrite it.

Alerting: aggregate >= 5 opens an *urgent* episode, >= 7 an *emergency* episode. An episode closes
after the score has stayed below its threshold for 2 hours, so one deterioration = one alert per
level. The alert id is a hash of (patient, level, episode start): it is the idempotency key.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field

PARAMS = ("resp_rate", "spo2", "sbp", "hr", "temp", "gcs")
STALE_MIN = {"resp_rate": 120, "spo2": 120, "sbp": 120, "hr": 120, "temp": 360, "gcs": 480, "fio2": 240}
VALID = {"resp_rate": (1, 80), "spo2": (50, 100), "sbp": (40, 300), "hr": (1, 300), "temp": (30, 45),
         "gcs": (3, 15), "fio2": (0.21, 1.0)}
MIN_PARAMS = 4
LEVELS = (("urgent", 5), ("emergency", 7))
CLOSE_AFTER_MIN = 120


def _band(x: float, bands: list[tuple[float, float, int]]) -> int:
    for lo, hi, pts in bands:
        if lo <= x <= hi:
            return pts
    return 0


def components(v: dict[str, float], on_oxygen: bool) -> dict[str, int]:
    c = {}
    if "resp_rate" in v:
        c["resp_rate"] = _band(v["resp_rate"], [(0, 8, 3), (9, 11, 1), (12, 20, 0), (21, 24, 2), (25, 1e9, 3)])
    if "spo2" in v:
        c["spo2"] = _band(v["spo2"], [(0, 91, 3), (92, 93, 2), (94, 95, 1), (96, 101, 0)])
    if "sbp" in v:
        c["sbp"] = _band(v["sbp"], [(0, 90, 3), (91, 100, 2), (101, 110, 1), (111, 219, 0), (220, 1e9, 3)])
    if "hr" in v:
        c["hr"] = _band(v["hr"], [(0, 40, 3), (41, 50, 1), (51, 90, 0), (91, 110, 1), (111, 130, 2), (131, 1e9, 3)])
    if "temp" in v:
        c["temp"] = _band(round(v["temp"], 1), [(0, 35.0, 3), (35.1, 36.0, 1), (36.1, 38.0, 0), (38.1, 39.0, 1), (39.1, 1e9, 2)])
    if "gcs" in v:
        c["consciousness"] = 0 if v["gcs"] >= 15 else 3
    c["oxygen"] = 2 if on_oxygen else 0
    return c


def alert_id(patient_id: str, level: str, opened_at: int) -> str:
    return hashlib.sha1(f"{patient_id}|{level}|{opened_at}".encode()).hexdigest()[:20]


@dataclass
class PatientState:
    """Event time is in integer minutes. ``apply`` returns output rows (dicts) with a ``kind``."""

    patient_id: str
    latest: dict[str, list] = field(default_factory=dict)     # param -> [value, event_time]
    clock: int = -10**9                                        # max event time seen
    last_emit: list | None = None                              # [score, n_fresh] last emitted
    open_since: dict[str, int | None] = field(default_factory=lambda: {lv: None for lv, _ in LEVELS})
    below_since: dict[str, int | None] = field(default_factory=lambda: {lv: None for lv, _ in LEVELS})
    stats: dict[str, int] = field(default_factory=lambda: {"events": 0, "quarantined": 0, "superseded": 0})

    # --- serialisation for Spark GroupState -------------------------------------------------
    def to_json(self) -> str:
        return json.dumps(self.__dict__, separators=(",", ":"))

    @classmethod
    def from_json(cls, s: str) -> PatientState:
        d = json.loads(s)
        return cls(**d)

    # --- core -----------------------------------------------------------------------------
    def apply(self, event_id: str, param: str, value: float | None, t: int) -> list[dict]:
        return self.apply_group(t, [(event_id, param, value)])

    def apply_group(self, t: int, events: list[tuple[str, str, float | None]]) -> list[dict]:
        """Apply all readings stamped with the same minute, then score once.

        Scoring after each reading would make the result depend on the order in which readings
        from the same minute arrived (and could open an alert on a half-updated vital set).
        Within the group, the reading with the highest event id wins for each parameter.
        """
        out: list[dict] = []
        valid: dict[str, tuple[str, float]] = {}
        for event_id, param, value in sorted(events, key=lambda e: e[0]):
            self.stats["events"] += 1
            lo, hi = VALID.get(param, (float("-inf"), float("inf")))
            if value is None or not (lo <= value <= hi):
                self.stats["quarantined"] += 1
                out.append({"kind": "quarantine", "patient_id": self.patient_id, "event_time": t, "event_id": event_id,
                            "param": param, "value": value, "reason": f"{param} outside [{lo}, {hi}]"})
                continue
            valid[param] = (event_id, value)
        changed = False
        for param, (_, value) in valid.items():
            held = self.latest.get(param)
            if held is not None and held[1] >= t:
                self.stats["superseded"] += 1      # a reading as new or newer is already held
                continue
            self.latest[param] = [value, t]
            changed = True
        if changed:
            self.clock = max(self.clock, t)
            out.extend(self._score())
        return out

    def _fresh(self) -> dict[str, float]:
        return {p: v for p, (v, ts) in self.latest.items() if self.clock - ts <= STALE_MIN.get(p, 120)}

    def _score(self) -> list[dict]:
        t = self.clock
        fresh = self._fresh()
        comp = components(fresh, on_oxygen=fresh.get("fio2", 0.21) > 0.21)
        n_fresh = sum(p in fresh for p in PARAMS)
        score = sum(comp.values())
        sufficient = n_fresh >= MIN_PARAMS
        out = []
        if self.last_emit != [score, n_fresh]:
            self.last_emit = [score, n_fresh]
            out.append({"kind": "score", "patient_id": self.patient_id, "event_time": t, "score": score,
                        "n_fresh": n_fresh, "sufficient": sufficient, "components": json.dumps(comp)})
        for level, thr in LEVELS:
            hit = sufficient and score >= thr
            if hit:
                self.below_since[level] = None
                if self.open_since[level] is None:
                    self.open_since[level] = t
                    out.append({"kind": "alert", "patient_id": self.patient_id, "event_time": t, "level": level,
                                "score": score, "alert_id": alert_id(self.patient_id, level, t),
                                "components": json.dumps(comp)})
            elif self.open_since[level] is not None:
                if self.below_since[level] is None:
                    self.below_since[level] = t
                if t - self.below_since[level] >= CLOSE_AFTER_MIN:
                    self.open_since[level] = None
                    self.below_since[level] = None
        return out
