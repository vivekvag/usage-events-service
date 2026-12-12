# Usage events service

Records usage events for a multi-tenant SaaS product and lets each tenant query its own usage.
Python 3.13, FastAPI, asyncpg, PostgreSQL 17.

## Run it

Needs Docker with about 8 GB RAM and 15 GB free disk for the full seed.

```sh
docker compose up -d --build --wait     # Postgres + API on http://localhost:8000
docker compose run --rm seed            # 50M events, ~4 min (SEED_EVENTS=1000000 for a quick one)
docker compose run --rm test            # 13 tests against a real Postgres
docker compose run --rm load            # k6: 60 s of mixed writes and reads (needs the seed)
WRITE_RPS=0 READ_RPS=500 docker compose run --rm load   # reads only; any rate of 0 drops that scenario
```

Start over: `docker compose down -v`. Tenant N's API key is `sk_test_N` (N = 1..1000).

```sh
curl -s localhost:8000/v1/usage?granularity=day -H 'authorization: Bearer sk_test_1'
```

## API

All endpoints take `Authorization: Bearer <api key>`. The tenant comes only from the key, never from the path or body, so one tenant cannot ask for another tenant's data.

| Endpoint | What it does |
|---|---|
| `POST /v1/events` | Up to 1000 events per batch: `{id, metric, quantity, timestamp}`. Returns `{inserted, duplicates}`. A retried event (same id and timestamp) is skipped, not counted twice. |
| `GET /v1/usage` | Totals per metric, bucketed by `hour` or `day` (UTC). Optional `start`, `end` (max 366 days), `metric`. Default: last 30 days by day. |
| `GET /v1/events` | Raw events, newest first, for audits and invoice disputes. `limit` up to 1000, `next_cursor` for the next page. |
| `GET /health` | Database reachable. |

Events must be within the last 30 days and at most 5 minutes in the future. Metrics are a fixed list: `api_requests`, `compute_ms`, `egress_bytes`, `emails_sent`, `storage_gb_hours`.

## Key decisions

1. **Two tables: raw events and hourly totals, written in one statement.** Usage queries read `usage_hourly`, never the 50M-row `events` table. One `INSERT ... RETURNING` feeds the totals, so totals only count events that were really inserted. A retry adds nothing, and the two tables cannot drift apart.
2. **Idempotency through the primary key.** `PRIMARY KEY (tenant_id, occurred_at, event_id)` plus `ON CONFLICT DO NOTHING`. The same index serves the raw-events read path, so there is no second index to maintain on every insert. The key includes the timestamp because Postgres requires the partition column in every unique key on a partitioned table. So a retry must resend the same timestamp; a client that restamps at send time would be counted twice. Deduplicating on id alone would need a separate table of seen ids.
3. **Events partitioned by month.** Old months are dropped whole (`DROP TABLE`) instead of deleted row by row. Queries only touch the months in their range: a 30-day page skipped 2 of 5 partitions in the plan below.
4. **Keyset paging, not OFFSET.** The cursor is the last `(timestamp, id)` returned. Page 1 and a page 60 days back cost the same (0.9 ms and 3.1 ms below).
5. **Sorted inserts, so no deadlocks.** Both inserts sort their rows, so two batches that touch the same rows lock them in the same order. A test fires overlapping batches at the same time and checks that every event is counted once.
6. **API keys stored as SHA-256 only, cached per process for 60 s.** Most requests skip the key lookup. A deleted key stops working within 60 s.
7. **Postgres only, no queue or cache.** The brief asks for PostgreSQL, and at the measured load it is enough. The 10× section says where that stops being true.
8. **Seed generated inside Postgres.** `generate_series` makes one UTC day per statement on 6 parallel workers. The primary key is dropped during the load and rebuilt once at the end. Tenant sizes are skewed (tenant 1 has 17.8% of all events, the smallest has 14,155), traffic peaks at midday, and each metric has its own quantity range.

## How I know it's fast

Measured on an Apple M2 laptop, with the Docker VM at 8 CPUs and 8 GB RAM. Postgres and the API (4 uvicorn workers, 10 connections each) run on the same VM as the k6 load generator.

### Seed: 50,000,000 events, 1,000 tenants, 90 days

| Step | Time |
|---|---|
| Insert 50M events + hourly totals | 104 s (~480k events/s) |
| Build primary key | 79 s |
| VACUUM ANALYZE | 30 s |
| **Total** | **213 s** |

Checked after the seed with `count(*)`: exactly 50,000,000 events. The sum of `usage_hourly` matches the raw events exactly, both event count and quantity, for all 1,000 tenants. After a 60 s load run that added 1.2M events, they still matched exactly.

Size: `events` 3.18 GiB table + 2.31 GiB index. `usage_hourly` 7.1M rows, 0.50 GiB + 0.45 GiB index.

### Load: k6, fixed arrival rate, 60 s, on top of the 50M seed

k6 sends requests at a fixed rate whatever the response time, so slow responses do not hide by slowing the sender. Writes use batches of 100 events. Tenants are picked with the same skew as the seed, so tenant 1 gets about 18% of the traffic.

| Load | Requests/s | Events stored/s | ingest p50 / p95 / p99 (ms) | 30-day usage p50 / p95 / p99 | events page p50 / p95 / p99 | Errors |
|---|---|---|---|---|---|---|
| **1×** (200 batches/s + 300 reads/s), run A | 500 | 19,999 | 4.3 / 12.1 / 112 | 5.6 / 10.3 / 124 | 2.0 / 5.4 / 81 | 0 |
| 1×, run B (fresh clone and seed) | 500 | 19,997 | 5.1 / 49.5 / 299 | 5.6 / 17.5 / 274 | 2.1 / 10.3 / 228 | 0 |
| 1×, run C | 500 | ~20,000 | 5.5 / 126 / 317 | 6.5 / 100 / 259 | 2.7 / 89 / 242 | 0 |
| 1×, run D | 500 | ~20,000 | 5.0 / 170 / 496 | 6.2 / 137 / 390 | 2.7 / 113 / 377 | 0 |
| 2×, run 1 | 1,000 | 39,998 | 12.2 / 439 / 803 | 9.4 / 383 / 670 | 4.7 / 372 / 675 | 0 |
| 2×, run 2 (45 s) | 1,000 | ~40,000 | 7.0 / 54 / 143 | not captured | 3.8 / 32 / 97 | 0 |
| 4× (45 s) | 733 of 2,000 offered | 29,024 of 80,000 offered | 6,928 / 24,864 / 35,396 | not captured | 6,749 / 25,100 / 38,065 | 0 |

At 1×, the median stays at 2 to 7 ms with 0 errors in all 4 runs, but the p99 targets in `loadtest/load.js` (500 ms for writes, 200 ms for reads) passed in only 1 of 4 runs. Reads ran at p99 228 to 390 ms in the other 3. During those runs, autovacuum scanned the 8.6M-row current-month partition (triggered by the inserts), 2 checkpoints took 3.5 to 4.9 s to flush, and the laptop's security agents used about 1.5 of its 8 cores. I did not separate how much each one contributes. So read 1× as: the median holds, and the p99 is limited by this shared laptop. 2× sits at the edge: one run passed and one did not. Run 1 stalled for about 4 s around the 30 s mark, and in-flight requests jumped from under 10 to 473. I did not pin down the cause of that stall. 4× falls over.

### Reads only: k6, 30 s per step, no writes

Same read mix as above: 50% 30-day usage by day, 30% 24-hour usage by hour, 20% events page.

| Reads/s offered | Served/s | 30-day usage p50 / p95 / p99 (ms) | 24 h usage p99 | events page p99 | Errors |
|---|---|---|---|---|---|
| 500 | 500 | 4.6 / 23 / 84 | 50 | 59 | 0 |
| 750 | 743 | 8.6 / 383 / 858 | 864 | 783 | 0 |
| 1,000 | 460 | 140 / 14,579 / 20,348 | 21,428 | 19,757 | 0 |

Read capacity on this laptop is between 500 and 750 reads/s. The usage query takes 93% of database time: at 500 reads/s it used about 1 core (2.5 ms per call), and at 750 about 3.5 cores (5.9 ms per call). The events page costs 0.14 ms per call. A 30-day view for a big tenant reads about 3,500 hourly rows that sit on about 3,500 different pages, because rows from all tenants are written hour by hour, side by side. During these runs, the laptop's load average was 21 to 39 on 8 cores, and k6 itself used 190 to 360% CPU on the same VM. So the absolute numbers are pessimistic. Which query dominates should not change on a quieter machine, since it is measured inside Postgres.

### Query plans for the biggest tenant (tenant 1, 8.9M events)

| Query | Plan | Time |
|---|---|---|
| 30 days of usage by day | Index scan on `usage_hourly`, 3,514 rows | 25.8 ms |
| Newest 100 events | Backward index scan, 2 of 5 partitions skipped | 0.9 ms |
| 100 events, 60 days back via cursor | Index-only scan | 3.1 ms |

A usage query reads at most hours × metrics rows (720 × 5 for 30 days). That number does not grow with event volume.

## What breaks first at 10×

### 10× traffic (200k events/s): writes break first, at about 2×

While the 2× and 4× runs ran, I sampled `pg_stat_activity` every 0.5 s to see what active connections were waiting on:

| Wait | 2× samples | 4× samples |
|---|---|---|
| Waiting for a row lock (`Lock:transactionid`) | 42 | **344** |
| Running on CPU | 190 | 320 |
| Waiting to write WAL (`LWLock:WALWrite`) | 111 | 294 |
| Waiting for WAL fsync (`IO:WalSync`) | 45 | 49 |

1. **Hot counter rows.** Every batch from one tenant in the same hour updates the same `usage_hourly` rows, one per metric. Each update holds the row lock until its commit is flushed to disk. So one big tenant's writes take turns, one after another, however many connections are open. At 4× that tenant sends about 140 batches/s into the same 4 to 8 rows (4 metrics, current and previous hour), and row-lock waits become the largest wait. CPU was not the limit: Postgres used 247% and the API 169% of 800% at 2×.
2. **WAL, the write-ahead log.** Every batch is its own commit, with its own WAL flush to disk. During the seed and load runs, all 10 checkpoints were triggered by WAL volume (the 2 GB cap) and none by the 15-minute timer (`pg_stat_checkpointer`: 10 requested, 0 timed).

Fixes, in the order I would try them:

- Spread each counter over 8 rows (a `slot` column: batch hash mod 8) and sum the slots on read. That gives 8× fewer lock collisions for 8× more rows read. Or stop updating counters on ingest: append events only, and roll up the totals every few seconds in a background job.
- Put a queue (Kafka or SQS) in front of ingest. The API returns 202 at once, and a few writers load large batches with `COPY`, giving fewer, bigger commits.
- Give the database a faster disk for WAL, and raise `max_wal_size` so checkpoints follow the timer.

### 10× data (500M events)

- Disk first: about 55 GB of events (32 GiB table + 23 GiB index), plus `usage_hourly`. Monthly partitions keep each index scan small. Retention becomes dropping old month partitions.
- Reads hold up as data grows: usage queries read `usage_hourly`, whose size per query does not depend on event count, and event pages use the index on recent partitions. 10× read traffic is a different story: reads top out at 500 to 750/s here, so it needs the daily rollup below, a short per-tenant cache, or read replicas.
- After that: read replicas for the usage endpoints, then split tenants across databases by `tenant_id` (for example with Citus) when one primary cannot take the writes.

## With more time

- The counter fix above (slots or background rollup), measured against the same k6 runs.
- A `usage_daily` table next to `usage_hourly`, so a 30-day view reads 30 rows per metric instead of 720. That is 24× fewer rows for the query that takes 93% of read time.
- A daily job (pg_cron) that creates future partitions. Today the service creates them at startup, 2 months ahead.
- Per-tenant rate limits, so one tenant cannot use up the shared connection pool.
- Run the load generator on a separate machine. Here it shares the 8 CPUs with Postgres and the API.
- Find the cause of the 4 s stall in the first 2× run.
