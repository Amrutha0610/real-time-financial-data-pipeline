# Operations and troubleshooting

## Everyday commands

```bash
docker compose ps                     # state of each service
docker compose logs -f stream         # what Spark is doing
docker compose exec postgres psql -U txstream -d payments -f /reports.sql
docker compose stop                   # stop, keep everything
docker compose down                   # remove containers, keep the data
docker compose down --volumes         # remove containers AND all data
```

## What to watch

| Question | Where |
|---|---|
| Is it keeping up? | `delivery_delay`: seconds from Kafka to PostgreSQL |
| Is every query moving? | `stream_batches`: latest commit per query |
| Is a source sending bad data? | `rejection_reasons` |
| Are totals missing late events? | `late_events` |
| Is it restarting? | `docker compose ps`, then the logs |

## Recovery

**The stream or the computer stopped.** Start it again. It continues from the checkpoints.

**PostgreSQL was down.** Nothing to do. The stream retries, restarts if needed, and catches up.

**A checkpoint is damaged, or a query's grouping changed.** Remove the checkpoints and replay:

```bash
docker compose stop stream
docker compose rm -f stream
docker volume rm txstream_checkpoints
docker compose up -d stream
```

This is safe because writes are idempotent, but it can only replay what Kafka still holds. Kafka
keeps messages for seven days by default.

**`Offsets out of range` or `Some data may have been lost`.** Kafka deleted messages before Spark
read them. The stream stops on purpose, because continuing would lose payments silently. Find out
what is missing first, then replay as above.

## Common problems

| Symptom | Fix |
|---|---|
| `Run scripts/init_env.sh first` | Create `.env` with `bash scripts/init_env.sh`. |
| `password authentication failed` | The database keeps the password it was created with. Restore the old `.env`, or remove the data with `docker compose down --volumes`. |
| Port 5432 is already in use | Set `POSTGRES_PORT` in `.env`. |
| Port 29092 or 3000 is already in use | Stop the other program, or change the port in `docker-compose.yml`. |
| `stream` exits with code 137 | It ran out of memory. Close other programs. The stream needs about 1.5 GB. |
| `verify` reports a mismatch while the stream runs | It may not have finished. Wait and run it again. |
| `verify` reports a mismatch after `live` | `verify` expects a database that holds only one `generate` scenario. |
| Everything stops on Windows after a while | WSL shuts down when no WSL terminal is open. Keep one open. The containers start again with it. |
