import base64
import hashlib
import os
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from pydantic import AwareDatetime, BaseModel, Field, field_validator

Metric = Literal["api_requests", "compute_ms", "egress_bytes", "emails_sent", "storage_gb_hours"]
MAX_BATCH = 1000
LATE_WINDOW = timedelta(days=30)  # events older than this are rejected; their month may already be invoiced
CLOCK_SKEW = timedelta(minutes=5)
KEY_CACHE_SECONDS = 60


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(
        os.environ["DATABASE_URL"],
        min_size=2,
        max_size=int(os.environ.get("POOL_SIZE", "10")),
        server_settings={"timezone": "UTC"},
    )
    app.state.tenants = {}  # sha256(api key) -> (tenant id, cached until)
    # ponytail: partitions are made at startup, two months ahead; a service that runs
    # longer than that without a restart needs a daily job (pg_cron) to call this.
    now = datetime.now(UTC)
    await app.state.pool.execute(
        "SELECT ensure_event_partitions($1, $2)", now - LATE_WINDOW - timedelta(days=31), now + timedelta(days=62)
    )
    yield
    await app.state.pool.close()


app = FastAPI(title="Usage events", lifespan=lifespan)


async def tenant_id(request: Request) -> int:
    """The tenant comes only from the API key, never from the path or body."""
    scheme, _, key = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not key:
        raise HTTPException(401, "missing bearer API key")
    digest = hashlib.sha256(key.encode()).digest()
    cache = request.app.state.tenants
    hit = cache.get(digest)
    if hit is None or hit[1] < time.monotonic():
        # Known keys are cached per process for KEY_CACHE_SECONDS: a revoked key (row deleted)
        # stops working within that time, and most requests skip the lookup.
        tid = await request.app.state.pool.fetchval("SELECT id FROM tenants WHERE api_key_hash = $1", digest)
        if tid is None:
            cache.pop(digest, None)
            raise HTTPException(401, "unknown API key")
        hit = cache[digest] = (tid, time.monotonic() + KEY_CACHE_SECONDS)
    return hit[0]


Tenant = Annotated[int, Depends(tenant_id)]


class Event(BaseModel):
    id: UUID = Field(description="Client-generated; a retry with the same id and timestamp is ignored")
    metric: Metric
    quantity: int = Field(ge=0, le=10**12)
    timestamp: AwareDatetime

    @field_validator("timestamp")
    @classmethod
    def in_window(cls, ts: datetime) -> datetime:
        now = datetime.now(UTC)
        if not now - LATE_WINDOW <= ts <= now + CLOCK_SKEW:
            raise ValueError(
                f"timestamp must be within the last {LATE_WINDOW.days} days"
                f" and at most {CLOCK_SKEW.seconds // 60} minutes in the future"
            )
        return ts


class EventBatch(BaseModel):
    events: list[Event] = Field(min_length=1, max_length=MAX_BATCH)


# Insert the batch and add the new events to the hourly totals in one statement, so totals
# only ever count events that were really inserted (duplicates add nothing). Both inserts
# are sorted so two batches that touch the same rows lock them in the same order: no deadlock.
INGEST_SQL = """
WITH ins AS (
    INSERT INTO events (tenant_id, occurred_at, event_id, metric, quantity)
    SELECT $1, e.occurred_at, e.event_id, e.metric::metric, e.quantity
    FROM unnest($2::timestamptz[], $3::uuid[], $4::text[], $5::bigint[]) AS e(occurred_at, event_id, metric, quantity)
    ORDER BY 2, 3
    ON CONFLICT DO NOTHING
    RETURNING occurred_at, metric, quantity
), totals AS (
    INSERT INTO usage_hourly AS u (tenant_id, hour, metric, quantity, events)
    SELECT $1, date_trunc('hour', occurred_at), metric, sum(quantity), count(*)
    FROM ins GROUP BY 2, 3 ORDER BY 2, 3
    ON CONFLICT (tenant_id, hour, metric)
    DO UPDATE SET quantity = u.quantity + excluded.quantity, events = u.events + excluded.events
)
SELECT count(*) FROM ins
"""


@app.post("/v1/events")
async def ingest(batch: EventBatch, tenant: Tenant, request: Request):
    ev = batch.events
    inserted = await request.app.state.pool.fetchval(
        INGEST_SQL,
        tenant,
        [e.timestamp for e in ev],
        [e.id for e in ev],
        [e.metric for e in ev],
        [e.quantity for e in ev],
    )
    return {"inserted": inserted, "duplicates": len(ev) - inserted}


def hour_floor(ts: datetime) -> datetime:
    return ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


@app.get("/v1/usage")
async def usage(
    tenant: Tenant,
    request: Request,
    start: AwareDatetime | None = None,
    end: AwareDatetime | None = None,
    granularity: Literal["hour", "day"] = "day",
    metric: Metric | None = None,
):
    """Totals per metric and per hour or UTC day. Totals are kept per hour, so start and end
    are rounded down to the hour; the response says which range it covers."""
    end = hour_floor(end or datetime.now(UTC) + timedelta(hours=1))
    start = hour_floor(start or end - timedelta(days=30))
    if not start < end <= start + timedelta(days=366):
        raise HTTPException(422, "need start < end and a range of at most 366 days")
    rows = await request.app.state.pool.fetch(
        """
        SELECT date_trunc($4, hour) AS bucket, metric::text, sum(quantity)::bigint AS quantity, sum(events)::bigint AS events
        FROM usage_hourly
        WHERE tenant_id = $1 AND hour >= $2 AND hour < $3 AND ($5::metric IS NULL OR metric = $5::metric)
        GROUP BY 1, 2 ORDER BY 1, 2
        """,
        tenant, start, end, granularity, metric,
    )
    totals: dict[str, dict[str, int]] = {}
    for r in rows:
        t = totals.setdefault(r["metric"], {"quantity": 0, "events": 0})
        t["quantity"] += r["quantity"]
        t["events"] += r["events"]
    return {
        "start": start,
        "end": end,
        "granularity": granularity,
        "totals": totals,
        "buckets": [dict(r) for r in rows],
    }


def encode_cursor(ts: datetime, event_id: UUID) -> str:
    return base64.urlsafe_b64encode(f"{ts.isoformat()}|{event_id}".encode()).decode()


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        ts, eid = base64.urlsafe_b64decode(cursor).decode().split("|")
        return datetime.fromisoformat(ts), UUID(eid)
    except ValueError:
        raise HTTPException(400, "bad cursor") from None


@app.get("/v1/events")
async def list_events(
    tenant: Tenant,
    request: Request,
    start: AwareDatetime | None = None,
    end: AwareDatetime | None = None,
    metric: Metric | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    cursor: str | None = None,
):
    """Raw events, newest first, for audits and invoice disputes. Keyset paging: pass
    next_cursor back to get the next page; cost per page does not grow with depth."""
    end = end or datetime.now(UTC) + CLOCK_SKEW
    start = start or end - timedelta(days=30)
    # The cursor is the last row already returned. Without one, start just below `end`
    # (the nil UUID sorts first, so nothing at exactly `end` is returned).
    after_ts, after_id = decode_cursor(cursor) if cursor else (end, UUID(int=0))
    rows = await request.app.state.pool.fetch(
        """
        SELECT occurred_at AS timestamp, event_id AS id, metric::text, quantity
        FROM events
        WHERE tenant_id = $1 AND occurred_at >= $2 AND (occurred_at, event_id) < ($3, $4)
          AND ($5::metric IS NULL OR metric = $5::metric)
        ORDER BY occurred_at DESC, event_id DESC
        LIMIT $6
        """,
        tenant, start, after_ts, after_id, metric, limit,
    )
    last = rows[-1] if len(rows) == limit else None
    return {
        "data": [dict(r) for r in rows],
        "next_cursor": encode_cursor(last["timestamp"], last["id"]) if last else None,
    }


@app.get("/health")
async def health(request: Request):
    await request.app.state.pool.fetchval("SELECT 1")
    return {"ok": True}
