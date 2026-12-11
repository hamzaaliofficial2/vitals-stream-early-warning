"""Kafka topic setup and the device-gateway producer that replays the faulty stream."""

from __future__ import annotations

import json
import os
import time

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("VITALS_KAFKA", "localhost:9094")
TOPIC = "vitals.raw"
FIELDS = ["event_id", "patient_id", "device_id", "param", "value", "event_time", "arrival_time"]


def recreate_topic(topic: str = TOPIC, partitions: int = 6, bootstrap: str = BOOTSTRAP) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        for f in admin.delete_topics([topic]).values():
            f.result()
        while topic in admin.list_topics(timeout=10).topics:
            time.sleep(0.5)
    for _ in range(20):  # deletion is asynchronous on the broker
        try:
            for f in admin.create_topics([NewTopic(topic, partitions, 1, config={"retention.ms": "-1"})]).values():
                f.result()
            return
        except Exception as exc:  # noqa: BLE001 - TOPIC_ALREADY_EXISTS while the delete settles
            if "already exists" not in str(exc).lower():
                raise
            time.sleep(1)


def produce(stream: pd.DataFrame, topic: str = TOPIC, bootstrap: str = BOOTSTRAP) -> dict:
    """Send events in arrival order, keyed by patient, timestamped with (replayed) arrival time.

    The producer itself is idempotent (no duplicates from its own retries): every duplicate in the
    topic is one the fault injector put there on purpose, so it can be counted.
    """
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "linger.ms": 20,
                  "batch.num.messages": 10000, "compression.type": "lz4", "queue.buffering.max.messages": 500000})
    t0 = time.perf_counter()
    for r in stream[FIELDS].itertuples(index=False):
        msg = json.dumps({"event_id": r.event_id, "patient_id": r.patient_id, "device_id": r.device_id,
                          "param": r.param, "value": float(r.value), "event_time": int(r.event_time),
                          "arrival_time": round(float(r.arrival_time), 3)}, separators=(",", ":"))
        while True:
            try:
                p.produce(topic, msg.encode(), key=r.patient_id.encode(), timestamp=int(r.arrival_time * 60_000))
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    p.flush(60)
    secs = time.perf_counter() - t0
    return {"messages": len(stream), "seconds": round(secs, 1), "msgs_per_sec": round(len(stream) / secs)}
