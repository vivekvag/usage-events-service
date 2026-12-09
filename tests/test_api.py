"""Runs against a real Postgres: `docker compose run --rm test`."""

import asyncio
import os
import random
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import httpx
import pytest
from fastapi.testclient import TestClient

from app.main import app, lifespan

A = {"authorization": "Bearer key-a"}
B = {"authorization": "Bearer key-b"}
HOUR = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=3)


async def reset_db() -> None:
    admin = await asyncpg.connect(os.environ["ADMIN_DATABASE_URL"])
    if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = 'usage_test'"):
        await admin.execute("CREATE DATABASE usage_test")
    await admin.close()
    db = await asyncpg.connect(os.environ["DATABASE_URL"])
    await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    await db.execute((Path(__file__).parent.parent / "db/schema.sql").read_text())
    await db.execute(
        "INSERT INTO tenants (name, api_key_hash) VALUES ('a', sha256('key-a')), ('b', sha256('key-b'))"
    )
    await db.close()


@pytest.fixture
def client():
    asyncio.run(reset_db())
    with TestClient(app) as c:
        yield c


def ev(minutes: int, metric="api_requests", quantity=1, id=None):
    ts = HOUR + timedelta(minutes=minutes)
    return {"id": str(id or uuid.uuid4()), "metric": metric, "quantity": quantity, "timestamp": ts.isoformat()}


def test_requires_a_known_api_key(client):
    assert client.get("/v1/usage").status_code == 401
    assert client.get("/v1/usage", headers={"authorization": "Bearer nope"}).status_code == 401


def test_retried_events_are_stored_and_counted_once(client):
    batch = {"events": [ev(5), ev(10, quantity=4), ev(70, "compute_ms", 250)]}
    assert client.post("/v1/events", json=batch, headers=A).json() == {"inserted": 3, "duplicates": 0}
    assert client.post("/v1/events", json=batch, headers=A).json() == {"inserted": 0, "duplicates": 3}
    # A duplicate inside one batch is also dropped.
    dup = ev(15)
    assert client.post("/v1/events", json={"events": [dup, dup]}, headers=A).json() == {"inserted": 1, "duplicates": 1}

    body = client.get("/v1/usage", params={"granularity": "hour"}, headers=A).json()
    assert body["totals"] == {
        "api_requests": {"quantity": 6, "events": 3},
        "compute_ms": {"quantity": 250, "events": 1},
    }
    assert [(b["bucket"], b["metric"], b["quantity"]) for b in body["buckets"]] == [
        (HOUR.isoformat(), "api_requests", 6),
        ((HOUR + timedelta(hours=1)).isoformat(), "compute_ms", 250),
    ]


def test_tenants_only_see_their_own_usage(client):
    client.post("/v1/events", json={"events": [ev(5)]}, headers=A)
    assert client.get("/v1/usage", headers=B).json()["totals"] == {}
    assert client.get("/v1/events", headers=B).json()["data"] == []
    assert len(client.get("/v1/events", headers=A).json()["data"]) == 1


def test_usage_by_day_with_metric_filter(client):
    client.post("/v1/events", json={"events": [ev(0, quantity=2), ev(90, quantity=3), ev(1, "emails_sent", 9)]}, headers=A)
    body = client.get("/v1/usage", params={"granularity": "day", "metric": "api_requests"}, headers=A).json()
    assert body["totals"] == {"api_requests": {"quantity": 5, "events": 2}}
    assert sum(b["quantity"] for b in body["buckets"]) == 5


def test_events_page_newest_first_without_gaps(client):
    sent = [ev(m) for m in (1, 2, 2, 3, 4)]  # two at the same instant: the id breaks the tie
    client.post("/v1/events", json={"events": sent}, headers=A)
    seen, cursor = [], None
    while True:
        params = {"limit": 2} | ({"cursor": cursor} if cursor else {})
        page = client.get("/v1/events", params=params, headers=A).json()
        seen += page["data"]
        if not (cursor := page["next_cursor"]):
            break
    assert sorted(e["id"] for e in seen) == sorted(e["id"] for e in sent)
    stamps = [e["timestamp"] for e in seen]
    assert stamps == sorted(stamps, reverse=True)


@pytest.mark.parametrize(
    "batch",
    [
        {"events": []},
        {"events": [ev(0)] * 1001},
        {"events": [ev(0, metric="gpu_hours")]},
        {"events": [ev(0, quantity=-1)]},
        {"events": [ev(-31 * 24 * 60)]},  # older than the 30-day late window
        {"events": [ev(24 * 60)]},  # in the future
        {"events": [ev(0) | {"timestamp": "2026-01-01T00:00:00"}]},  # no time zone
    ],
)
def test_rejects_bad_batches(client, batch):
    assert client.post("/v1/events", json=batch, headers=A).status_code == 422


def test_concurrent_overlapping_batches_count_each_event_once():
    """20 batches race over the same 200 events in different orders. Every event is stored
    once and the hourly totals match the stored events exactly: no double count, no deadlock."""
    asyncio.run(reset_db())
    events = [ev(random.randrange(0, 180), quantity=random.randrange(1, 100)) for _ in range(200)]
    batches = [random.sample(events, 120) for _ in range(20)]

    async def run():
        async with lifespan(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
                replies = await asyncio.gather(*(c.post("/v1/events", json={"events": b}, headers=A) for b in batches))
                totals = (await c.get("/v1/usage", headers=A)).json()["totals"]["api_requests"]
            stored = await app.state.pool.fetchrow("SELECT count(*) AS events, sum(quantity) AS quantity FROM events")
        return replies, totals, dict(stored)

    replies, totals, stored = asyncio.run(run())
    assert all(r.status_code == 200 for r in replies)
    distinct = {e["id"] for b in batches for e in b}
    assert sum(r.json()["inserted"] for r in replies) == len(distinct) == stored["events"]
    assert totals == stored
