# Usage events service

Records usage events for a multi-tenant SaaS product and lets each tenant query its own usage. Python 3.13, FastAPI, asyncpg, PostgreSQL 17.

## Run (needs Docker with 8 GB RAM, and 15 GB free disk for the full seed)

```sh
docker compose up -d --build --wait   # Postgres and the API on :8000
docker compose run --rm seed          # 50M events in about 4 min; SEED_EVENTS=1000000 for a quick run
docker compose run --rm test          # 13 tests against a real Postgres
docker compose run --rm load          # k6, 60 s of mixed writes and reads; needs the seed
docker compose down -v                # stop and wipe the database
```

Ports taken? Set `PORT` or `POSTGRES_PORT` before `up`. The load test reads `WRITE_RPS`, `READ_RPS`, `BATCH` and `LOAD_DURATION`. A rate of 0 drops that scenario, so `WRITE_RPS=0 READ_RPS=500` runs reads only.

Run the seed before sending events by hand. It stops if `events` already has rows.

## Verify

Tenant N's API key is `sk_test_N`, for N from 1 to 1000.

```sh
H='authorization: Bearer sk_test_7'
BODY='{"events":[{"id":"'$(uuidgen)'","metric":"emails_sent","quantity":5,"timestamp":"'$(date -u +%Y-%m-%dT%H:%M:%SZ)'"}]}'
curl -s -X POST localhost:8000/v1/events -H "$H" -H 'content-type: application/json' -d "$BODY"
```

1. The POST returns `{"inserted":1,"duplicates":0}`. Send it again and it returns `{"inserted":0,"duplicates":1}`.
2. `curl -s "localhost:8000/v1/usage?granularity=hour&metric=emails_sent&start=$(date -u +%Y-%m-%dT%H:00:00Z)" -H "$H"` shows quantity 5 and 1 event, so the retry was not counted.
3. `curl -s "localhost:8000/v1/events?limit=1&metric=emails_sent" -H "$H"` returns the event first, with a `next_cursor` for the next page.
4. The same call with `sk_test_8` does not return it.
5. No key or an unknown key returns 401. An unknown metric, a negative quantity or a timestamp without a timezone returns 422.

## Assumptions

- The API key alone identifies the tenant. The database stores only its SHA-256 hash.
- Metrics are a fixed list: `api_requests`, `compute_ms`, `egress_bytes`, `emails_sent`, `storage_gb_hours`. Adding one takes `ALTER TYPE metric ADD VALUE` and the same name in `app/main.py`.
- Quantities are whole numbers from 0 to 10^12.
- The API rejects events older than 30 days, because their month may already be invoiced, and events more than 5 minutes in the future.
- A client retries with the same event id and timestamp.
- Usage buckets are UTC hours or UTC days.
- No tenant admin API, UI or cloud deployment, since the brief does not ask for them.

## Key design decisions

- **Hourly totals written with the events.** One SQL statement inserts the batch and adds only the rows it really inserted to `usage_hourly`. Usage queries read that table and never touch the 50M-row `events` table. A retry adds nothing, and the totals cannot drift from the events.
- **Idempotency in the primary key.** The key is `(tenant_id, occurred_at, event_id)`, with `ON CONFLICT DO NOTHING`. The same index serves the events read path, so each insert updates only one index. Postgres requires the partition column in every unique key on a partitioned table, so the timestamp is part of the key. A client that restamps a retry would be counted twice. Deduplicating on the id alone needs a separate table of seen ids.
- **Monthly partitions.** Retention drops a whole month with `DROP TABLE`. Postgres skips partitions outside a query's time range.
- **Keyset paging.** The cursor is the last `(timestamp, id)` returned, so a page 60 days back costs 3.1 ms against 0.9 ms for page 1.
- **No deadlocks.** Both inserts sort their rows, so concurrent batches lock shared rows in the same order. A test sends overlapping batches at once and checks that each event counts once.
- **API key cache.** Each worker caches a key for 60 s. A deleted key stops working within 60 s.
- **Postgres only.** There is no queue or cache. The 10× section says where that stops working.
- **Seed inside Postgres.** `generate_series` builds one UTC day per statement on 6 workers, and the seed builds the primary key once at the end. Tenant sizes are skewed: tenant 1 has 17.8% of events and the smallest has 14,155. Traffic peaks at midday UTC.

## API

Every endpoint takes `Authorization: Bearer <api key>`. The tenant comes from the key, never from the path or body.

| Method | Path | Returns |
|---|---|---|
| POST | `/v1/events` | Up to 1000 events `{id, metric, quantity, timestamp}`. Returns `{inserted, duplicates}`. |
| GET | `/v1/usage` | Totals per metric by `hour` or `day`. Optional `start`, `end` (366 days at most) and `metric`. Default is the last 30 days by day. |
| GET | `/v1/events` | Raw events, newest first, for audits and invoice disputes. `limit` up to 1000, `cursor` from `next_cursor`. |
| GET | `/health` | 200 when the database answers. |

`/v1/usage` rounds `start` and `end` down to the hour, and the response states the range it covers. A bad body returns 422, a bad cursor 400, and a missing or unknown key 401.

## How I know it's fast

All numbers come from an Apple M2 laptop. The Docker VM has 8 CPUs and 8 GB RAM, shared by Postgres, the API (4 uvicorn workers with 10 connections each) and k6.

### Seed: 50M events, 1,000 tenants, 90 days

| Step | Time |
|---|---|
| Insert events and hourly totals | 104 s, about 480k events/s |
| Build the primary key | 79 s |
| VACUUM ANALYZE | 30 s |
| Total | 213 s |

`count(*)` returns exactly 50,000,000. The `usage_hourly` sums match `events` for every tenant, in both event count and quantity. They still matched after a load run added 1.2M events. `events` takes 3.18 GiB plus 2.31 GiB of index, and `usage_hourly` has 7.1M rows in 0.95 GiB.

### Mixed load

k6 sends at a fixed rate whatever the response time, so slow responses cannot slow the sender down. Each batch has 100 events. Tenants follow the seed's skew, so tenant 1 gets about 18% of the traffic. Latencies are p50 / p99 in ms.

| Load | Served/s | Events stored/s | Ingest | 30-day usage | Events page | Errors |
|---|---|---|---|---|---|---|
| 1×: 200 batches/s and 300 reads/s, 4 runs | 500 | 20,000 | 4 to 6 / 112 to 496 | 6 to 7 / 124 to 390 | 2 to 3 / 81 to 377 | 0 |
| 2×, 2 runs | 1,000 | 40,000 | 7 to 12 / 143 to 803 | 9 / 670 (1 run) | 4 to 5 / 97 to 675 | 0 |
| 4×, 1 run | 733 of 2,000 | 29,024 of 80,000 | 6,928 / 35,396 | not captured | 6,749 / 38,065 | 0 |

The median holds up to 2×, and 4× falls over. The p99 targets in `loadtest/load.js` are 500 ms for writes and 200 ms for reads. They passed in 1 of 4 runs at 1×. During the failing runs, autovacuum scanned the 8.6M-row current partition, 2 checkpoints took 3.5 and 4.9 s to flush, and security agents on the laptop used about 1.5 cores. I did not measure how much each one contributed. One 2× run stalled for about 4 s, and I did not find the cause.

### Reads only

The read mix is 50% 30-day usage, 30% 24-hour usage and 20% events page, for 30 s per step.

| Reads/s offered | Served/s | 30-day usage p50 / p95 / p99 (ms) | Events page p99 | Errors |
|---|---|---|---|---|
| 500 | 500 | 4.6 / 23 / 84 | 59 | 0 |
| 750 | 743 | 8.6 / 383 / 858 | 783 | 0 |
| 1,000 | 460 | 140 / 14,579 / 20,348 | 19,757 | 0 |

Read capacity here is 500 to 750 reads/s. The usage query takes 93% of database time, at 2.5 ms per call at 500 reads/s and 5.9 ms at 750. The events page costs 0.14 ms. A 30-day view for a big tenant reads about 3,500 hourly rows from about 3,500 pages, because the API writes every tenant's rows hour by hour, side by side. The laptop's load average was 21 to 39 during these runs, and k6 used 2 to 3.5 cores of the same VM, so a quieter machine would serve more.

### Query plans for tenant 1 (8.9M events)

| Query | Plan | Time |
|---|---|---|
| 30 days of usage by day | Index scan on `usage_hourly`, 3,514 rows | 25.8 ms |
| Newest 100 events | Backward index scan, 2 of 5 partitions pruned | 0.9 ms |
| 100 events from 60 days back | Index-only scan | 3.1 ms |

A usage query reads at most hours times metrics rows, 3,600 for 30 days. That number does not grow with event volume.

## What breaks first at 10×

### Writes, at about 2×

I sampled `pg_stat_activity` every 0.5 s during the 2× and 4× runs. Each sample counts what the active connections were waiting on.

| Wait | 2× | 4× |
|---|---|---|
| Row lock (`Lock:transactionid`) | 42 | 344 |
| Running on CPU | 190 | 320 |
| WAL write (`LWLock:WALWrite`) | 111 | 294 |
| WAL fsync (`IO:WalSync`) | 45 | 49 |

1. Hot counter rows. All batches from one tenant in the same hour update the same `usage_hourly` rows, and each holds its row lock until the commit reaches disk. At 4×, tenant 1 sends about 140 batches/s into the same 4 to 8 rows, so they run one at a time. CPU was not the limit: at 2×, Postgres used 2.5 cores and the API 1.7 of 8.
2. WAL. Every batch is its own commit with its own flush. WAL volume triggered all 10 checkpoints, and the 15-minute timer triggered none.

Fixes, in the order I would try them:

- Spread each counter over 8 rows with a `slot` column, and sum the slots on read. Or append events only, and roll up totals every few seconds in a background job.
- Put a queue such as Kafka in front of ingest. The API returns 202, and a few writers load large batches with `COPY`, so there are fewer and bigger commits.
- Move WAL to a faster disk and raise `max_wal_size`, so the timer triggers checkpoints instead.

### Reads, at 500 to 750/s

Ten times today's 300 reads/s is past this laptop's limit. A `usage_daily` table would let a 30-day view read 30 rows per metric instead of 720. A short per-tenant cache and read replicas come next.

### Data, at 500M events

Disk runs out first: about 55 GB for `events`. Usage queries do not slow down, because they read `usage_hourly`, and event pages read only recent partitions. Past one machine, split tenants across databases by `tenant_id`, for example with Citus.

## With more time

- Build the counter fix and the `usage_daily` table, and rerun the same k6 runs.
- Create future partitions in a daily job such as pg_cron. Today the API creates them at startup, 2 months ahead.
- Add per-tenant rate limits, so one tenant cannot use up the connection pool.
- Run k6 on a separate machine.
- Find the cause of the 4 s stall at 2×.
