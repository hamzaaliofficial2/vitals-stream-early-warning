"""End to end through Kafka, Spark and Postgres (needs `docker compose up -d`; ~1 min).

Runs a small faulty stream twice: once straight through, once with a crash after a committed
batch. Both must produce exactly the alerts the batch reference produces from the same events.
"""

import pandas as pd
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.spark]

TOPIC = "vitals.test"


def _feed():
    from vitalstream.feed import Faults, inject

    rows = []
    for p in range(40):
        for h in range(30):
            sick = 10 <= h < 16 and p % 2 == 0
            v = {"resp_rate": 26 if sick else 16, "spo2": 90 if sick else 97, "sbp": 88 if sick else 120,
                 "hr": 135 if sick else 72, "temp": 37.0, "gcs": 15}
            rows += [{"patient_id": f"T{p:02d}", "param": k, "value": float(x), "event_time": p * 3 + h * 60} for k, x in v.items()]
    clean = pd.DataFrame(rows).sort_values("event_time", kind="stable").reset_index(drop=True)
    clean["device_id"] = clean["patient_id"] + "-m"
    clean["event_id"] = clean["patient_id"] + "-" + clean.groupby("patient_id").cumcount().astype(str).str.zfill(5)
    stream, _ = inject(clean, Faults(p_buffer=0.0, p_gap=0.0, p_duplicate=0.1, p_artefact=0.01, seed=3))
    return stream


@pytest.fixture(scope="module")
def setup():
    from vitalstream.kafka_io import produce, recreate_topic
    from vitalstream.stream import spark_session

    stream = _feed()
    recreate_topic(TOPIC, partitions=3)
    produce(stream, topic=TOPIC)
    return stream, spark_session("vitalstream-test", cores=2)


@pytest.mark.parametrize("crash", [None, 2])
def test_stream_matches_reference_exactly(setup, tmp_path, crash):
    from vitalstream import reference
    from vitalstream.bench import _alerts
    from vitalstream.sink import reset
    from vitalstream.stream import StreamConfig, run

    stream, spark = setup
    reset()
    r = run(StreamConfig(watermark_min=600, max_offsets_per_trigger=1500, crash_after_batch=crash, topic=TOPIC,
                         checkpoint=str(tmp_path / "ckpt")), spark)
    expected = reference.run(stream.drop_duplicates("event_id").sort_values("event_time", kind="stable"))["alert"]
    got = _alerts()
    assert r["restarts"] == (1 if crash is not None else 0)
    assert len(expected) == 20 * 2                                   # 20 sick patients x (urgent, emergency)
    assert sorted(got["alert_id"]) == sorted(expected["alert_id"])   # same alerts, none twice
