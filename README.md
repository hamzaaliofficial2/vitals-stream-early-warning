# vitals-stream-early-warning

A streaming NEWS2 early-warning pipeline for ward and ICU vital signs. Bedside devices publish readings to Kafka. A Spark Structured Streaming job keeps a running NEWS2 score per patient and writes scores and deterioration alerts to Postgres. A small API serves the alert queue to the nursing station.

NEWS2 itself is simple arithmetic. The hard part is that device feeds are unreliable, and the alert stream must still be correct:

- **Late readings.** Devices buffer readings during transport or a Wi-Fi dropout, then send them in a burst.
- **Duplicates.** Readings are retried at least once.
- **Artefacts.** A probe falls off and reports SpO2 0 or HR 400.
- **Gaps.** Some readings never arrive.
- **Crashes.** The job can restart in the middle of writing a micro-batch.

The question this project measures is: **how many alerts does the pipeline lose or duplicate, compared with an alert engine that saw the clean record?**

## Data

The data is PhysioNet/CinC Challenge 2012: 12,000 ICU stays with charted vitals, open access under ODC-By 1.0. `scripts/fetch_data.sh` downloads it, and it is never committed. 11,836 stays have vitals.

`feed.py` turns the charts into two event streams:

| | events |
|---|---|
| clean record (one reading per parameter per minute; invasive SBP preferred over cuff) | 2,099,076 |
| what the devices sent | 2,134,327 |
| …of which duplicates (2%) | 41,597 |
| …buffered and sent late (3% of readings, held 30–180 min) | 14,697 |
| …artefacts (out-of-range values, 0.3%) | 2,203 |
| lost, never sent (1%) | 6,346 |

Most readings arrive within seconds (arrival delay p50 0.14 min, p99 1.9 min). The tail is the buffered devices, with a maximum delay of 183 min.

## NEWS2 as streaming state (`news2.py`)

NEWS2 here follows the RCP 2017 bands for respiratory rate, SpO2 (scale 1), systolic BP, heart rate, temperature, consciousness (from GCS) and supplemental oxygen. Each patient's state holds the latest value of each parameter, with its event time. The state rules are:

- **Freshness.** A parameter counts only while fresh: 2 h for cardiorespiratory parameters, 6 h for temperature, 8 h for GCS.
- **Minimum inputs.** A score needs at least 4 fresh parameters. Otherwise it is emitted as `insufficient`, so the ward can see that a monitor is off rather than a falsely reassuring 0. 6.4% of scores are insufficient.
- **Newer wins.** A late reading only replaces the held value if it is newer. Same-minute ties are broken by event id, so the result does not depend on arrival order.
- **Quarantine.** Out-of-range values never enter the score. They are written to a `quarantine` table instead.
- **Alert episodes.** A score of 5 or more opens an *urgent* episode, and 7 or more an *emergency* episode. An episode closes after 2 h below threshold, so one deterioration produces one alert, not one alert per reading.
- **Alert ids.** Each alert has a deterministic id, `sha1(patient | level | opened_at)`.

The same `PatientState` class runs in three places: inside Spark (`applyInPandasWithState`), in the reference engine (`reference.py`) and in the unit tests. This guarantees that a difference in alerts is a pipeline effect, not a logic fork.

## Pipeline (`stream.py`, `sink.py`)

```
vitals.raw (Kafka, 6 partitions, keyed by patient)
  -> parse JSON -> withWatermark(event_time) -> dropDuplicatesWithinWatermark(event_id)
  -> groupBy(patient).applyInPandasWithState(PatientState, EventTimeTimeout 12 h)
  -> foreachBatch: news2_scores, alerts, quarantine -> Postgres (one transaction per batch)
```

- **Lateness within a micro-batch is free.** Inside a batch, each patient's readings are applied in event-time order.
- **Lateness across batches** is handled by the newer-wins rule.
- **The watermark** decides how late a reading may be and still be accepted. It also bounds both state stores.

The sink is exactly-once on top of Spark's at-least-once `foreachBatch`, using two defences in the same transaction:

1. **Batch fence.** The sink checks `stream_batches(query_name, batch_id)` first. If the row exists, the batch was committed before the crash and is skipped. Otherwise the fence row is written in the same transaction as the data. The fence key includes a per-checkpoint id, because a new checkpoint restarts batch ids at 0.
2. **Idempotent keys.** Alerts are written with `ON CONFLICT (alert_id) DO NOTHING` through a COPY into a staging table. A full replay from a *new* checkpoint therefore cannot duplicate alerts either.

## Results (`reports/bench.json`)

All results come from the full 2.13 M-event stream, replayed through Kafka and run with Spark 4.0 in local mode on 6 cores. The bench took 22 minutes.

### Two references, so device losses and pipeline losses are not mixed up

- **truth**: alerts from the clean record, in order.
- **best case**: alerts from what the devices actually sent, deduplicated and sorted by event time. This is the best *any* pipeline could do with this data.

| | alerts | recall vs truth | precision vs truth |
|---|---|---|---|
| truth | 37,073 (18,141 urgent, 18,932 emergency; 10,671 patients) | | |
| best case | 37,048 | 0.9928 | 0.9935 |

The devices alone cost 0.7% of alerts, through lost readings and artefacts. No pipeline can get those back.

### Watermark sweep

| watermark | late readings dropped | recall vs truth | precision vs truth | recall vs best case | precision vs best case | dedupe state (peak rows) | throughput |
|---|---|---|---|---|---|---|---|
| 0 min | 3,593 | 0.9908 | 0.9918 | 0.9980 | 0.9984 | 49,041 | 13.3k ev/s |
| 15 min | 3,267 | 0.9910 | 0.9921 | 0.9981 | 0.9986 | 49,041 | 13.0k ev/s |
| 60 min | 2,544 | 0.9913 | 0.9924 | 0.9985 | 0.9989 | 49,041 | 13.3k ev/s |
| 240 min | 426 | 0.9923 | 0.9931 | 0.9995 | 0.9996 | 56,988 | 13.3k ev/s |

1. **The watermark matters far less than expected.** Even a zero-minute watermark keeps 99.8% of the alerts that were achievable. Most "late" readings arrive in the same micro-batch as their neighbours, and in-batch event-time ordering absorbs them. Only readings that cross a batch boundary *and* fall behind the watermark are dropped.
2. **What a long watermark buys is old readings.** At 240 min, nearly every buffered reading is accepted (426 dropped), and the stream comes within 0.05% of the best case. The cost is 16% more deduplication state. Per-patient state stayed at about 750 rows in every run, since that is one row per patient on the unit.
3. **Alerts are not delayed by the pipeline's design.** The reading that triggered an alert reached Kafka 0.04 min (median) after it was taken. Only 0.26% of alerts depended on a reading more than 15 minutes old, and those came from buffered devices.

The default is 60 min. A reading buffered longer than that is older than its own NEWS2 freshness window by the time it arrives, so the alert it raises would be retrospective ([ADR 0002](docs/adr/0002-watermark-is-a-clinical-staleness-decision.md)).

### Exactly-once under a crash

The job is killed immediately after micro-batch 20 commits to Postgres, and before Spark records the batch in its commit log. It is then restarted from its checkpoint. Spark replays batch 20.

| sink | restarts | alert rows | distinct alerts | duplicates | rows written by batch 20 |
|---|---|---|---|---|---|
| naive (plain INSERT) | 1 | 37,873 | 37,034 | **839** | 1,678 (twice) |
| fenced + idempotent | 1 | 37,034 | 37,034 | **0** | 839 (once, 44 batches fenced) |
| …then replay the entire topic from a brand-new checkpoint | | 37,034 → **37,034** | | 0 | |

Checkpoint-based restarts alone do not make a database sink exactly-once. The naive sink paged the ward 839 extra times from a single crash. With the fence and the idempotent ids, the restart and even a full reprocessing from scratch are no-ops for the alert queue.

### Throughput

| stage | rate |
|---|---|
| Producer (confluent-kafka, idempotent, keyed by patient) | 114k msgs/s |
| Spark job, end to end into Postgres | 13k events/s. A 750-bed hospital sending six parameters per patient per minute produces about 75 events/s, roughly 170× less. |

## API (`api.py`, port 8600)

| endpoint | purpose |
|---|---|
| `GET /alerts?level=emergency` | the nursing station queue (open alerts, newest first) |
| `POST /alerts/{id}/ack` | acknowledge (idempotent: a second ack returns the first one's user and time) |
| `GET /patients/{id}/news2` | score history with components and the `insufficient` flag |
| `GET /pipeline` | recent fenced batches and seconds since the last commit |

## Run it

```bash
docker compose up -d --wait                  # Kafka (9094) + Postgres (5447)
uv venv -p 3.12 .venv && uv pip install -e ".[dev]"    # needs a JDK 17 for Spark
scripts/fetch_data.sh                         # PhysioNet 2012, ~100 MB
vitalstream feed                              # data/feed/{clean,stream,lost}.parquet
vitalstream produce                           # -> Kafka topic vitals.raw
vitalstream stream --watermark 60             # Spark job -> Postgres
vitalstream stream --sink naive --crash-after-batch 20   # watch the duplicates appear
vitalstream bench                             # everything above -> reports/bench.json
vitalstream serve
```

Tests:

- `pytest -m "not integration"`: 11 tests on the state machine (bands, ordering, staleness, episodes, quarantine, JSON round-trip), the fault injector and alert matching, no infrastructure needed.
- `pytest -m integration`: runs a small topic through the real Kafka → Spark → Postgres path, with and without an injected crash. It asserts that the alert ids equal the reference engine's.

## Layout

```
src/vitalstream/
  news2.py      NEWS2 scoring + PatientState (the one implementation)
  feed.py       PhysioNet charts -> clean record + faulty device stream
  reference.py  batch reference engine + alert matching
  kafka_io.py   topic setup, idempotent producer
  stream.py     Spark Structured Streaming job
  sink.py       fenced, idempotent Postgres sink (and the naive one)
  bench.py      the experiments above
  api.py, cli.py
sql/schema.sql  alert store
docs/adr/       design decisions
```

## Limitations

- PhysioNet 2012 is ICU charting, roughly hourly with denser bursts. Bedside monitors stream every few seconds, which would mean more volume and the same logic.
- Device faults are injected at fixed rates. A real feed's fault mix should be measured first, and the watermark set from it.
- NEWS2 is a ward tool, and many ICU patients score high continuously. The alert counts here measure pipeline fidelity, not clinical yield.
