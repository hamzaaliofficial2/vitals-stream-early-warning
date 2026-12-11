import itertools

import pandas as pd
import pytest

from vitalstream import reference
from vitalstream.feed import Faults, inject
from vitalstream.news2 import CLOSE_AFTER_MIN, PatientState, alert_id, components


@pytest.mark.parametrize("vitals, o2, expected", [
    ({"resp_rate": 16, "spo2": 97, "sbp": 120, "hr": 70, "temp": 37.0, "gcs": 15}, False, 0),
    ({"resp_rate": 26, "spo2": 90, "sbp": 88, "hr": 135, "temp": 34.8, "gcs": 12}, True, 3 + 3 + 3 + 3 + 3 + 3 + 2),
    ({"resp_rate": 22, "spo2": 94, "sbp": 105, "hr": 95, "temp": 38.5, "gcs": 15}, False, 2 + 1 + 1 + 1 + 1),
    ({"temp": 36.05}, False, 1),     # binary 36.05 is 36.0499..., charted as 36.0 -> 1 point
])
def test_news2_components(vitals, o2, expected):
    assert sum(components(vitals, o2).values()) == expected


def _vitals(st, t, **v):
    return st.apply_group(t, [(f"e{t}-{k}", k, float(x)) for k, x in v.items()])


NORMAL = {"resp_rate": 16, "spo2": 97, "sbp": 120, "hr": 70, "temp": 37.0, "gcs": 15}
SICK = {"resp_rate": 26, "spo2": 90, "sbp": 88, "hr": 135, "temp": 37.0, "gcs": 15}   # 3+3+3+3 = 12


def test_one_alert_per_episode_and_reopen_after_close():
    st = PatientState("p")
    _vitals(st, 0, **NORMAL)
    out = _vitals(st, 60, **SICK)
    assert {r["level"] for r in out if r["kind"] == "alert"} == {"urgent", "emergency"}
    assert not [r for r in _vitals(st, 120, **SICK) if r["kind"] == "alert"]           # still open: no re-page
    _vitals(st, 180, **NORMAL)
    _vitals(st, 180 + CLOSE_AFTER_MIN - 60, **NORMAL)
    assert not [r for r in _vitals(st, 180 + CLOSE_AFTER_MIN - 30, **SICK) if r["kind"] == "alert"]  # dip too short
    _vitals(st, 400, **NORMAL)
    _vitals(st, 400 + CLOSE_AFTER_MIN, **NORMAL)                                          # closed now
    again = [r for r in _vitals(st, 400 + CLOSE_AFTER_MIN + 60, **SICK) if r["kind"] == "alert"]
    assert len(again) == 2 and again[0]["alert_id"] == alert_id("p", again[0]["level"], 400 + CLOSE_AFTER_MIN + 60)


def test_stale_readings_are_not_scored_and_too_few_cannot_alert():
    st = PatientState("p")
    _vitals(st, 0, **SICK)
    out = _vitals(st, 200, temp=37.0, gcs=15)    # monitor readings now 200 min old (limit 120)
    score = [r for r in out if r["kind"] == "score"][-1]
    assert score["n_fresh"] == 2 and not score["sufficient"] and score["score"] == 0


def test_artefacts_quarantined_and_out_of_order_does_not_overwrite():
    st = PatientState("p")
    out = st.apply("a", "hr", 0.0, 10)
    assert out[0]["kind"] == "quarantine" and "hr" not in st.latest
    st.apply("b", "hr", 80.0, 20)
    assert st.apply("c", "hr", 150.0, 15) == [] and st.latest["hr"] == [80.0, 20]
    assert st.stats == {"events": 3, "quarantined": 1, "superseded": 1}


def test_same_minute_group_is_order_independent():
    events = [("p-00001", "hr", 135.0), ("p-00002", "resp_rate", 26.0), ("p-00003", "sbp", 88.0),
              ("p-00004", "spo2", 90.0), ("p-00005", "sbp", 130.0)]
    outs = []
    for perm in itertools.permutations(events):
        st = PatientState("p")
        _vitals(st, 0, temp=37.0, gcs=15)
        outs.append(st.apply_group(10, list(perm)))
    assert all(o == outs[0] for o in outs)
    assert st.latest["sbp"] == [130.0, 10]      # highest event id wins within the minute


def test_state_json_round_trip_preserves_behaviour():
    a = PatientState("p")
    _vitals(a, 0, **SICK)
    b = PatientState.from_json(a.to_json())
    assert _vitals(a, 30, hr=40) == _vitals(b, 30, hr=40)


def _clean(n_pat=30, hours=12):
    rows = []
    for p in range(n_pat):
        for h in range(hours):
            for k, v in NORMAL.items():
                rows.append({"patient_id": f"P{p}", "param": k, "value": float(v + (h % 3)), "event_time": p * 7 + h * 60})
    df = pd.DataFrame(rows).sort_values("event_time", kind="stable").reset_index(drop=True)
    df["device_id"] = df["patient_id"] + "-dev"
    df["event_id"] = df["patient_id"] + "-" + df.groupby("patient_id").cumcount().astype(str).str.zfill(5)
    return df


def test_fault_injection_is_labelled_and_consistent():
    clean = _clean()
    stream, lost = inject(clean, Faults(p_buffer=0.3, p_duplicate=0.1, p_gap=0.1, p_artefact=0.05, seed=1))
    assert (stream["arrival_time"] >= stream["event_time"]).all()
    assert stream["arrival_time"].is_monotonic_increasing
    dups = stream[stream["fault"] == "duplicate"]
    assert len(dups) and dups["event_id"].isin(stream.loc[stream["fault"] != "duplicate", "event_id"]).all()
    assert not set(lost["event_id"]) & set(stream["event_id"])
    assert len(stream.drop_duplicates("event_id")) + len(lost) == len(clean)
    late = stream[stream["fault"] == "late"]
    assert (late["arrival_time"] - late["event_time"] >= 1).all()


def test_match_alerts_counts_duplicates_and_tolerance():
    truth = pd.DataFrame({"alert_id": ["a", "b"], "patient_id": ["p", "q"], "level": ["urgent", "urgent"], "event_time": [100, 500]})
    got = pd.DataFrame({"alert_id": ["a", "a", "x", "y"], "patient_id": ["p", "p", "q", "r"],
                        "level": ["urgent"] * 4, "event_time": [100, 100, 700, 50]})
    m = reference.match_alerts(truth, got, tolerance_min=60)
    assert (m["duplicate_deliveries"], m["matched"], m["missed"], m["spurious"]) == (1, 1, 1, 2)
