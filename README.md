# Real-Time Financial Data Pipeline

Card payments flow through Kafka into Spark Structured Streaming, which stores each payment once,
keeps one-minute totals, and flags suspicious activity in PostgreSQL. The results stay correct when
events arrive twice, late or broken, and when parts of the system fail.

> **Independent portfolio project.** All data is synthetic. Everything runs on one computer with
> Docker. The fraud rules are simple examples, not a real fraud model.

## The problem

A fictional payments company wants to notice suspicious card activity soon after it happens. Its
event stream is imperfect, as real ones are:

- producers retry, so the same payment can arrive more than once;
- phones lose signal, so events can arrive minutes or hours late;
- some messages are malformed, and some clocks are wrong;
- Spark or the database can stop at any moment.

Counting a payment twice, or losing one, is not acceptable.

## The solution

```mermaid
flowchart LR
    G[Transaction<br/>generator] --> K[(Kafka)]
    K --> S[Spark Structured<br/>Streaming]
    S -. invalid .-> D[(Dead-letter<br/>topic)]
    S --> P[(PostgreSQL)]
    P --> M[SQL reports<br/>and Grafana]
```

| Requirement | How it is met |
|---|---|
| Event-time windows | One-minute totals per category; events up to 10 minutes late still count |
| Duplicates | Removed by event ID in Spark, and again by the primary key in PostgreSQL |
| Failures | Checkpointed offsets and one idempotent transaction per batch |
| Outages | Writes are retried, then the container restarts and continues where it stopped |
| Bad messages | Sent to a dead-letter topic and stored with every reason they failed |
| Wrong clocks | Events from the future are rejected before they can distort the time windows |
| Monitoring | Views for delay, rejects, late events, alerts and progress, with a Grafana dashboard |

| Alert rule | Condition |
|---|---|
| `large_amount` | One payment above its category's limit |
| `velocity` | 6 or more payments by one account within a minute |
| `many_countries` | One account paying in 3 or more countries within 10 minutes |

[docs/architecture.md](docs/architecture.md) explains the decisions and their trade-offs.

## Technology

Python 3.12, Apache Kafka 4.3, Spark Structured Streaming 3.5, PostgreSQL 17, Grafana 13, Docker
Compose, pytest and GitHub Actions.

## Quick start

You need Docker with Compose, Python 3 (only to create passwords) and about 2.5 GB of free memory.
On Windows, use WSL2.

```bash
git clone https://github.com/Amrutha0610/real-time-financial-data-pipeline.git
cd real-time-financial-data-pipeline

bash scripts/init_env.sh                   # creates .env with random passwords
docker compose up -d --build               # Kafka, PostgreSQL and the stream
docker compose run --rm tools generate     # 30 simulated minutes of payments
docker compose run --rm tools verify       # compare with independently computed results
docker compose exec postgres psql -U txstream -d payments -f /reports.sql
```

`verify` can report a mismatch while the stream is still working. Wait a few seconds and repeat it.

**Dashboard:** run `docker compose --profile dashboard up -d grafana`, open
<http://localhost:3000>, and sign in as `admin` with `GRAFANA_ADMIN_PASSWORD` from `.env`.

**Live traffic:** `docker compose run --rm tools live --minutes 5` sends payments stamped with the
current time. In Grafana, change the time range to the last 15 minutes.

**Stop:** `docker compose down` keeps the data. Add `--volumes` to delete it.

## Example output

`verify` after the quick start:

```text
check                              expected         actual  result
transactions stored once               6039           6039  ok
total amount                     5345775.96     5345775.96  ok
rejected messages                        21             21  ok
minute and category totals              150            150  ok
alert windows                            32             32  ok
planted fraud found                       9              9  ok
false alarms (by chance)                  3              3  ok
```

The three false alarms are ordinary customers who happened to pay in three countries within ten
minutes. The rule works as written, and shows why simple rules need tuning.

Part of the monitoring report:

```text
      rule      | account_id | started  | windows |               detail
----------------+------------+----------+---------+-------------------------------------
 many_countries | A00175     | 11:56:00 |       4 | paid in AU, CA, FR, US
 velocity       | A00518     | 12:00:00 |       4 | 9 payments in one minute
 large_amount   | A00952     | 12:00:24 |       1 | electronics payment of 11295.98 USD
```

![Grafana dashboard with payment totals, rejected messages and fraud incidents](docs/dashboard.jpg)

*The dashboard after the quick start and one minute of live traffic.*

With live traffic of 200 payments a minute on one laptop, the median time from Kafka to PostgreSQL
was 4.8 seconds. The stream starts a batch every 5 seconds. This is one short run, not a benchmark.

## Breaking it on purpose

```bash
docker compose down --volumes     # deletes this project's data; the drill needs an empty pipeline
bash scripts/failure_drill.sh
```

The drill kills the stream while it is processing, restarts it, then stops PostgreSQL for 20
seconds. At the end, every payment, total and alert must match the independent calculation.

Result of one run, shortened:

```text
2. Killing the stream after 1460 events
   stream is making progress again (after 16s)
3. Stopping PostgreSQL for 20 seconds after 2919 events
4. Waiting for the stream to finish and comparing with the expected results
transactions stored once              12078          12078  ok
total amount                    11145105.39    11145105.39  ok
minute and category totals              300            300  ok
alert windows                            68             68  ok
Retried writes: 5
```

## Tests

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest tests/unit                                  # no services needed

docker compose up -d --wait kafka postgres         # integration tests also need Java 17
set -a; source .env; set +a
pytest tests/integration
```

The integration tests use the real Kafka, Spark and PostgreSQL, with a separate database and topics
for each test. They check that:

- all results match a second implementation of the rules in plain Python
  ([expected.py](src/txstream/expected.py));
- a crash after the database commit, but before Spark's checkpoint, changes nothing;
- window state survives a restart, and a full replay without checkpoints gives the same results;
- late events and a clock set to 2099 are handled as documented;
- messages the database cannot store, such as a malformed ID, are rejected instead of stopping the
  stream forever.

## Project structure

```text
├── src/txstream/
│   ├── config.py       settings, rule limits, watermark
│   ├── generator.py    repeatable synthetic payments, defects and fraud patterns
│   ├── kafka_io.py     topics and producer
│   ├── events.py       parsing and validation
│   ├── streams.py      the four streaming queries
│   ├── sink.py         idempotent PostgreSQL writes and retries
│   ├── expected.py     independent calculation of the correct results
│   └── cli.py          generate, live, run, verify
├── sql/                schema, monitoring views, reports, read-only role
├── grafana/            data source and dashboard
├── scripts/            password setup and failure drill
├── tests/              unit and integration tests
├── docs/               architecture, operations
├── Dockerfile
└── docker-compose.yml
```

## Configuration

`scripts/init_env.sh` creates `.env` from [.env.example](.env.example) with random passwords. Git
ignores `.env`. Services accept connections from your own computer only, and Grafana uses a
read-only database account.

## Documentation

- [Architecture and design decisions](docs/architecture.md)
- [Operations and troubleshooting](docs/operations.md)

## Limitations

- One Kafka broker and one Spark process, so this shows correctness and recovery, not high
  availability or production throughput. No load test was run.
- Traffic between containers is not encrypted or authenticated in Kafka.
- The dead-letter topic can contain repeats after a failure.
- Alerts are stored, not sent to anyone.
- Alert limits are fixed. Real systems compare a payment with the account's own history.

## Possible improvements

- A schema registry with Avro or Protobuf messages
- Alert delivery by email or chat
- Per-account baselines instead of fixed limits
- Several brokers and a Spark cluster with shared checkpoint storage
- Partitioning and retention for the `transactions` table
