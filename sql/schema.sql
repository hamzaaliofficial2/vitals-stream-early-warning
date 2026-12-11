-- Alert store written by the streaming job. Event times are minutes on the replay clock.

CREATE TABLE IF NOT EXISTS news2_scores (
    patient_id   text     NOT NULL,
    event_time   bigint   NOT NULL,
    score        smallint NOT NULL,
    n_fresh      smallint NOT NULL,
    sufficient   boolean  NOT NULL,
    components   jsonb    NOT NULL,
    PRIMARY KEY (patient_id, event_time)
);

-- One row per alert episode. alert_id = hash(patient, level, episode start): the idempotency key.
CREATE TABLE IF NOT EXISTS alerts (
    alert_id     text        PRIMARY KEY,
    patient_id   text        NOT NULL,
    level        text        NOT NULL CHECK (level IN ('urgent', 'emergency')),
    event_time   bigint      NOT NULL,
    score        smallint    NOT NULL,
    components   jsonb       NOT NULL,
    batch_id     bigint      NOT NULL,
    emitted_at   timestamptz NOT NULL DEFAULT now(),
    status       text        NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'acknowledged')),
    acked_by     text,
    acked_at     timestamptz
);
CREATE INDEX IF NOT EXISTS alerts_open ON alerts (status, event_time) WHERE status = 'open';
CREATE INDEX IF NOT EXISTS alerts_patient ON alerts (patient_id, event_time);

-- The naive sink: what a plain INSERT per micro-batch produces (no key, no batch fencing).
CREATE TABLE IF NOT EXISTS alerts_naive (
    alert_id     text   NOT NULL,
    patient_id   text   NOT NULL,
    level        text   NOT NULL,
    event_time   bigint NOT NULL,
    batch_id     bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine (
    event_id     text   PRIMARY KEY,
    patient_id   text   NOT NULL,
    param        text   NOT NULL,
    value        double precision,
    reason       text   NOT NULL,
    event_time   bigint NOT NULL
);

-- Batch fencing: a micro-batch id is committed in the same transaction as its rows. A replayed
-- batch (after a crash between the sink commit and Spark's own checkpoint commit) is skipped.
CREATE TABLE IF NOT EXISTS stream_batches (
    query_name   text        NOT NULL,
    batch_id     bigint      NOT NULL,
    rows_written integer     NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (query_name, batch_id)
);
