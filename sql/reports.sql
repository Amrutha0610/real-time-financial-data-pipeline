-- Monitoring reports. Run with:
--   docker compose exec postgres psql -U txstream -d payments -f /reports.sql
\pset footer off

\echo 'Payments by category'
SELECT category, sum(tx_count) AS payments, sum(total_amount) AS total_amount
FROM category_minutes
GROUP BY category
ORDER BY total_amount DESC;

\echo 'Fraud alerts, with overlapping windows joined into incidents'
SELECT rule, account_id, to_char(started_at, 'HH24:MI:SS') AS started, windows, detail
FROM alert_incidents
ORDER BY started_at, rule
LIMIT 15;

\echo 'Rejected messages by reason'
SELECT reason, messages FROM rejection_reasons ORDER BY messages DESC, reason;

\echo 'Stored events left out of the minute totals because they were too late'
SELECT window_start, category, missing_from_totals FROM late_events ORDER BY 1, 2 LIMIT 10;

\echo 'Seconds from Kafka to PostgreSQL, latest minutes'
SELECT minute, events, round(p50_seconds::numeric, 1) AS p50, round(p95_seconds::numeric, 1) AS p95
FROM delivery_delay
ORDER BY minute DESC
LIMIT 5;

\echo 'Progress of each streaming query'
SELECT query_name, count(*) AS batches, sum(batch_rows) AS rows_handled,
       max(committed_at)::timestamptz(0) AS last_commit
FROM stream_batches
GROUP BY query_name
ORDER BY query_name;
