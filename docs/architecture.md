# Architecture

```mermaid
flowchart LR
    G[Generator] -->|keyed by account| K[(transactions.raw<br/>3 partitions)]
    K --> L[ledger]
    K --> C[category_totals]
    K --> V[velocity]
    K --> N[countries]
    subgraph Spark Structured Streaming
        L
        C
        V
        N
    end
    L -. invalid .-> D[(transactions.dead-letter)]
    L --> P[(PostgreSQL)]
    C --> P
    V --> P
    N --> P
    P --> M[SQL reports<br/>and Grafana]
```

## The four queries

| Query | Produces | State kept |
|---|---|---|
| `ledger` | Every valid payment once, large-amount alerts, rejected messages | None |
| `category_totals` | One-minute count and amount per merchant category | Recent event IDs, open windows |
| `velocity` | Accounts with 6 or more payments in one minute | Recent event IDs, open windows |
| `countries` | Accounts paying in 3 or more countries within 10 minutes | Recent event IDs, open windows |

Each query has its own checkpoint. If one fails, the process stops them all and exits, Docker
starts it again, and every query continues from its own position.

Reading the topic four times is simpler to reason about than sharing one stream, and costs little
at this scale. With high traffic, validated events should go to a second topic so that parsing
happens once.

## Design decisions

### Exactly-once results
Spark can run a micro-batch twice: if it stops after writing results but before recording that in
its checkpoint, it repeats the batch. The database makes the repeat harmless:

1. The batch is copied to a staging table that is emptied first.
2. One transaction merges it into the final tables using their keys. A payment that exists is
   skipped. A window total is replaced by the same value.

So delivery is at least once, and the results are the same as if it were exactly once. A test stops
every query at exactly that moment.

The dead-letter topic has no such protection: a repeated batch can publish a message twice. Its key
is the original partition and offset, so a consumer can recognise repeats. The `rejected_events`
table has each message once.

### Two kinds of duplicate protection
Spark drops repeated event IDs before calculating windows, but it can only remember them for as
long as the watermark. The `transactions` table's primary key has no time limit, so it is what
guarantees that a payment is stored once.

### Event time, late events and the watermark
Windows use the time a payment happened, not the time it arrived. The watermark is the newest event
time seen minus 10 minutes. An event older than that may no longer change a window.

Such events are still stored in the ledger. The `late_events` view shows how many are missing from
the totals, so the difference is visible rather than silent.

Spark moves the watermark between batches, not within one. A very late event is therefore still
counted if it is read in the same batch as the events that make it late. Whether such an event is in
the totals can depend on batch timing, so `verify` leaves out windows from before the scenario.

### Clocks that are wrong
The watermark follows the newest event time, so a single event dated 2099 would move it forward by
decades and make every normal event late. Events dated more than 5 minutes after Kafka received
them are therefore rejected before they can reach the watermark.

### Sliding windows for alerts
A burst from 12:00:50 to 12:01:10 is split by fixed one-minute windows and missed. Windows that
start every 15 seconds catch any burst that lasts up to 45 seconds. The cost is that each event
belongs to four windows, and one burst raises several alerts. The `alert_incidents` view joins
overlapping windows into one incident.

### Bad messages
Every reason a message fails is recorded, not only the first. Nothing is dropped: the message goes
to the dead-letter topic and, with its position and reasons, to `rejected_events`.

Validation also covers what PostgreSQL cannot store, such as an ID that is not a UUID or text with a
NUL character. Such a message would otherwise fail the batch again after every restart.

### Database outages
A failed write is retried with growing pauses for up to a minute. After that the query fails, the
container restarts and Spark continues from the checkpoint. Meanwhile Kafka holds the events.

### Kafka
Messages are keyed by account, so each account's events stay in order within a partition. The
producer is idempotent, so its own retries cannot create duplicates, and it reports an error unless
Kafka confirmed every message.

## Limits of this design

- **One broker, one copy of the data.** Losing the Kafka volume loses unread events.
- **Partitions that fall behind.** The watermark covers all partitions. If one lags more than 10
  minutes of event time behind the others, its events count as late.
- **State is on local disk.** A cluster would need shared storage for checkpoints.
- **Changing a query's grouping or state** makes its checkpoint unusable. The query must restart
  with a new one and replay from Kafka, which is safe because writes are idempotent.
- **Fraud rules are examples.** They find the patterns that were planted. They are not a real fraud
  model.
