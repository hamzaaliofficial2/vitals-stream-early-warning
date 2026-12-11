# 0001: Exactly-once is the sink's job: fence by checkpoint + batch, and make alert ids idempotent

## Status
Accepted

## Context
Spark Structured Streaming checkpoints source offsets and state, but `foreachBatch` is at-least-once. When the job dies after the Postgres commit and before Spark writes its own commit log, the batch is replayed on restart. For a paging system, a replayed alert means a nurse is paged twice for the same deterioration.

We measured this. We killed the job once, right after batch 20 committed. With plain INSERTs, the restart wrote 839 duplicate alerts (`reports/bench.json`, `exactly_once.naive`).

## Decision
The sink does all of its work in one Postgres transaction per micro-batch, with two independent guards:

1. **Batch fence.** It first checks `stream_batches` for `(query_name, batch_id)`. If the row exists, the batch was committed before and is skipped as a whole. Otherwise it writes the rows and inserts the fence row in the same transaction, so rows and fence commit together or not at all. `query_name` includes a random id written next to the checkpoint (`{checkpoint}.fence`), because a new checkpoint restarts batch ids at 0. Without that id, a fresh run would skip its first 44 batches as "already done".
2. **Idempotent rows.** Alerts carry `alert_id = sha1(patient | level | episode opened_at)`. That id is a function of the data, not of when or how often it was processed. Rows go in through COPY into a staging table, then `INSERT … ON CONFLICT DO NOTHING`.

## Consequences
- After a crash and restart, there are 0 duplicates. A full replay of the topic into the same database from a brand-new checkpoint (where the fence cannot help) also leaves the alert count unchanged at 37,034 → 37,034.
- Alert ids are deterministic only because the state machine is order-independent within a minute (ties broken by event id). That property is tested (`test_same_minute_group_is_order_independent`), and it is load-bearing.
- Scores (`news2_scores`, keyed on patient and event_time) and quarantined readings (keyed on event_id) are written the same way. Every table the fenced sink touches is idempotent on its own, so the fence is an optimisation (it skips work on a replay), not the only guard.
- Kafka transactions would not help here, because the side effect lands in Postgres, not in Kafka.
