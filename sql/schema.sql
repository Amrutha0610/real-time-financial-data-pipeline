-- Tables, staging tables and monitoring views. Runs once, when the database is first created.

CREATE TABLE transactions (
    event_id     uuid PRIMARY KEY,
    event_time   timestamptz    NOT NULL,
    account_id   text           NOT NULL,
    merchant_id  text           NOT NULL,
    category     text           NOT NULL,
    country      text           NOT NULL,
    amount       numeric(12, 2) NOT NULL CHECK (amount > 0),
    currency     text           NOT NULL,
    produced_at  timestamptz    NOT NULL,
    stored_at    timestamptz    NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX transactions_event_time ON transactions (event_time);
CREATE INDEX transactions_account ON transactions (account_id, event_time);
CREATE INDEX transactions_stored_at ON transactions (stored_at);

CREATE TABLE category_minutes (
    window_start  timestamptz    NOT NULL,
    category      text           NOT NULL,
    tx_count      bigint         NOT NULL,
    total_amount  numeric(18, 2) NOT NULL,
    updated_at    timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, category)
);

-- The subject is the event for large_amount and the account for the window rules.
CREATE TABLE alerts (
    rule          text        NOT NULL,
    subject       text        NOT NULL,
    account_id    text        NOT NULL,
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL,
    detail        text        NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rule, subject, window_start)
);

CREATE TABLE rejected_events (
    kafka_partition  int         NOT NULL,
    kafka_offset     bigint      NOT NULL,
    produced_at      timestamptz NOT NULL,
    reasons          text[]      NOT NULL,
    payload          text,
    PRIMARY KEY (kafka_partition, kafka_offset)
);

CREATE TABLE stream_batches (
    query_name    text        NOT NULL,
    batch_id      bigint      NOT NULL,
    batch_rows    bigint      NOT NULL, -- messages for the ledger, changed windows for the others
    committed_at  timestamptz NOT NULL,
    PRIMARY KEY (query_name, batch_id)
);

-- Staging tables are refilled for every micro-batch. They skip the write-ahead log because
-- losing them in a crash is harmless: Spark repeats the batch.
CREATE SCHEMA staging;
CREATE UNLOGGED TABLE staging.transactions (
    produced_at timestamptz, event_id text, event_time timestamptz, account_id text,
    merchant_id text, category text, country text, amount numeric(12, 2), currency text,
    is_large boolean
);
CREATE UNLOGGED TABLE staging.rejected_events (
    partition int, "offset" bigint, produced_at timestamptz, payload text, reasons text
);
CREATE UNLOGGED TABLE staging.category_minutes (
    window_start timestamptz, category text, tx_count bigint, total_amount numeric(22, 2)
);
CREATE UNLOGGED TABLE staging.velocity_alerts (
    account_id text, window_start timestamptz, window_end timestamptz, detail text
);
CREATE UNLOGGED TABLE staging.countries_alerts (LIKE staging.velocity_alerts);

-- One burst triggers several overlapping windows. This view joins them into one incident.
CREATE VIEW alert_incidents AS
WITH marked AS (
    SELECT *,
           window_start > max(window_end) OVER (
               PARTITION BY rule, subject ORDER BY window_start
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS is_new
    FROM alerts
), numbered AS (
    SELECT *,
           count(*) FILTER (WHERE is_new) OVER (
               PARTITION BY rule, subject ORDER BY window_start
           ) AS incident
    FROM marked
)
SELECT rule,
       account_id,
       min(window_start) AS started_at,
       max(window_end)   AS ended_at,
       count(*)          AS windows,
       -- The longest text is the fullest one: 10 payments over 9, four countries over three.
       (array_agg(detail ORDER BY length(detail) DESC, detail DESC))[1] AS detail,
       min(created_at)   AS detected_at
FROM numbered
GROUP BY rule, subject, account_id, incident;

-- Time from Kafka receiving an event to it being stored.
CREATE VIEW delivery_delay AS
SELECT date_trunc('minute', stored_at) AS minute,
       count(*) AS events,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - produced_at))
           AS p50_seconds,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - produced_at))
           AS p95_seconds
FROM transactions
GROUP BY 1;

CREATE VIEW rejection_reasons AS
SELECT reason, count(*) AS messages, max(produced_at) AS last_seen
FROM rejected_events, unnest(reasons) AS reason
GROUP BY reason;

-- Stored events that the minute totals do not include, because they arrived after the watermark.
-- While the stream is busy, it can also list events that the totals query has not reached yet.
CREATE VIEW late_events AS
WITH stored AS (
    SELECT date_trunc('minute', event_time) AS window_start, category, count(*) AS n
    FROM transactions
    GROUP BY 1, 2
)
SELECT s.window_start, s.category, s.n - coalesce(m.tx_count, 0) AS missing_from_totals
FROM stored s
LEFT JOIN category_minutes m USING (window_start, category)
WHERE s.n <> coalesce(m.tx_count, 0);
