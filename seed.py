"""Seed tenants and events: `docker compose run --rm seed`.

Shape (override with env): SEED_EVENTS=50_000_000 over SEED_DAYS=90 full UTC days before
today, SEED_TENANTS=1000. Tenant sizes are skewed (tenant 1 is ~18% of all events, the
smallest has a few thousand), traffic peaks at midday UTC, each metric has its own mix and
quantity range. Tenant N's API key is sk_test_N.

Events are generated inside Postgres (generate_series), one UTC day per statement, several
days at a time. Each statement also writes that day's hourly totals, the same way the API
does. The primary key is dropped during the load and rebuilt once at the end: one sorted
build is far faster than 50M random inserts into a growing index.
"""

import asyncio
import os
import time
from datetime import UTC, datetime, timedelta

import asyncpg

EVENTS = int(os.environ.get("SEED_EVENTS", 50_000_000))
DAYS = int(os.environ.get("SEED_DAYS", 90))
TENANTS = int(os.environ.get("SEED_TENANTS", 1000))
WORKERS = int(os.environ.get("SEED_WORKERS", 6))

# power(random(), 4) skews tenant ids towards 1. The inner subquery draws the random numbers
# once per row; the outer one turns them into a tenant, a time of day, a metric and a quantity.
DAY_SQL = """
WITH ins AS (
    INSERT INTO events (tenant_id, occurred_at, event_id, metric, quantity)
    SELECT
        1 + floor($3::int * power(r_tenant, 4))::int,
        $1::timestamptz + make_interval(secs => 43200 * r_time),           -- two uniforms summed: peak at noon
        gen_random_uuid(),
        m,
        CASE m
            WHEN 'api_requests'     THEN 1 + floor(50 * power(r_qty, 3))
            WHEN 'compute_ms'       THEN 1 + floor(60000 * power(r_qty, 2))
            WHEN 'egress_bytes'     THEN floor(50e6 * power(r_qty, 3))
            WHEN 'emails_sent'      THEN 1 + floor(500 * power(r_qty, 4))
            ELSE                         1 + floor(1000 * r_qty)
        END::bigint
    FROM (
        SELECT r_tenant, r_time, r_qty,
            (CASE WHEN r_metric < 0.55 THEN 'api_requests'
                  WHEN r_metric < 0.75 THEN 'compute_ms'
                  WHEN r_metric < 0.87 THEN 'egress_bytes'
                  WHEN r_metric < 0.95 THEN 'emails_sent'
                  ELSE 'storage_gb_hours' END)::metric AS m
        FROM (
            SELECT random() AS r_tenant, random() + random() AS r_time, random() AS r_qty, random() AS r_metric
            FROM generate_series(1, $2)
        ) draws
    ) rows
    RETURNING tenant_id, occurred_at, metric, quantity
)
INSERT INTO usage_hourly AS u (tenant_id, hour, metric, quantity, events)
SELECT tenant_id, date_trunc('hour', occurred_at), metric, sum(quantity), count(*)
FROM ins GROUP BY 1, 2, 3
ON CONFLICT (tenant_id, hour, metric)
DO UPDATE SET quantity = u.quantity + excluded.quantity, events = u.events + excluded.events
"""


def log(t0: float, msg: str) -> None:
    print(f"[{time.monotonic() - t0:7.1f}s] {msg}", flush=True)


async def main() -> None:
    t0 = time.monotonic()
    settings = {"timezone": "UTC", "synchronous_commit": "off", "work_mem": "256MB"}
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=WORKERS, max_size=WORKERS, server_settings=settings)

    if await pool.fetchval("SELECT EXISTS (SELECT 1 FROM events)"):
        log(t0, "events already seeded; `docker compose down -v` to start over")
        return

    await pool.execute(
        """
        INSERT INTO tenants (id, name, api_key_hash)
        SELECT i, 'tenant-' || i, sha256(convert_to('sk_test_' || i, 'UTF8'))
        FROM generate_series(1, $1) i
        ON CONFLICT DO NOTHING
        """,
        TENANTS,
    )
    first_day = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=DAYS)
    await pool.execute("SELECT ensure_event_partitions($1, $2)", first_day, datetime.now(UTC) + timedelta(days=62))
    await pool.execute("ALTER TABLE events DROP CONSTRAINT events_pkey")
    log(t0, f"{TENANTS} tenants; loading {EVENTS:,} events over {DAYS} days with {WORKERS} workers")

    per_day, extra = divmod(EVENTS, DAYS)
    days = asyncio.Queue()
    for i in range(DAYS):
        days.put_nowait((first_day + timedelta(days=i), per_day + (1 if i < extra else 0)))
    done = 0

    async def worker() -> None:
        nonlocal done
        while not days.empty():
            day, n = days.get_nowait()
            await pool.execute(DAY_SQL, day, n, TENANTS)
            done += n
            log(t0, f"{day:%Y-%m-%d}  {done:>12,} / {EVENTS:,}")

    await asyncio.gather(*(worker() for _ in range(WORKERS)))

    log(t0, "building primary key")
    await pool.execute("SET maintenance_work_mem = '1GB'; ALTER TABLE events ADD PRIMARY KEY (tenant_id, occurred_at, event_id)")
    log(t0, "vacuum analyze")
    await pool.execute("VACUUM ANALYZE events")
    await pool.execute("VACUUM ANALYZE usage_hourly")
    sizes = await pool.fetch(
        """
        SELECT 'events' AS t, sum(pg_table_size(c.oid)) AS heap, sum(pg_indexes_size(c.oid)) AS idx, sum(c.reltuples) AS est_rows
        FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = 'events'::regclass
        UNION ALL
        SELECT 'usage_hourly', pg_table_size('usage_hourly'), pg_indexes_size('usage_hourly'), count(*) FROM usage_hourly
        """
    )
    for r in sizes:
        log(t0, f"{r['t']:<13} rows {int(r['est_rows']):>12,}  table {r['heap'] / 2**30:5.2f} GiB  indexes {r['idx'] / 2**30:5.2f} GiB")
    log(t0, "done")
    await pool.close()


asyncio.run(main())
