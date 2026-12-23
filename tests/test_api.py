import asyncio
import uuid

import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.core import database
from app.main import app


@pytest_asyncio.fixture
async def client():
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c


@pytest_asyncio.fixture
async def topic(client):
    name = f"t-{uuid.uuid4().hex}"
    r = await client.post("/api/v1/topics", json={"name": name, "partition_count": 3})
    assert r.status_code == 201
    return name


async def publish(client, topic, payload, key=None):
    r = await client.post(f"/api/v1/topics/{topic}/publish",
                          json={"payload": payload, "idempotency_key": key})
    assert r.status_code == 200
    return r.json()


async def consume(client, topic, group="g1", **extra):
    r = await client.post(f"/api/v1/topics/{topic}/consume",
                          json={"group_name": group, **extra})
    assert r.status_code == 200
    return r.json()["messages"]


async def ack(client, message, success, group="g1"):
    return await client.post("/api/v1/messages/ack", json={
        "message_id": message["id"], "receipt": message["receipt"],
        "group_name": group, "success": success,
    })


async def make_visible():
    """Skip the backoff / timeout wait."""
    await database.pool.execute("UPDATE deliveries SET visible_at = NOW()")


async def test_health(client):
    assert (await client.get("/health")).json()["status"] == "ok"


async def test_duplicate_topic_rejected(client, topic):
    r = await client.post("/api/v1/topics", json={"name": topic})
    assert r.status_code == 409


async def test_payload_round_trip(client, topic):
    payload = {"note": "it's ok", "paid": True, "x": None}
    await publish(client, topic, payload)
    assert (await consume(client, topic))[0]["payload"] == payload


async def test_concurrent_publish_same_key(client, topic):
    results = await asyncio.gather(*[publish(client, topic, {"n": 1}, "k") for _ in range(20)])
    assert sum(r["status"] == "published" for r in results) == 1
    assert len({r["message_id"] for r in results}) == 1


async def test_every_group_gets_every_message(client, topic):
    await consume(client, topic, "early")
    await publish(client, topic, {"n": 1})
    assert len(await consume(client, topic, "early")) == 1
    assert len(await consume(client, topic, "late")) == 1


async def test_concurrent_consumers_get_no_duplicates(client, topic):
    for n in range(100):
        await publish(client, topic, {"n": n})
    batches = await asyncio.gather(*[consume(client, topic) for _ in range(10)])
    ids = [m["id"] for batch in batches for m in batch]
    assert len(ids) == len(set(ids))


async def test_retry_then_dead_letter(client, topic):
    await publish(client, topic, {"n": 1})
    for expected in ["pending", "pending", "dead"]:
        message = (await consume(client, topic))[0]
        assert (await ack(client, message, False)).json()["status"] == expected
        assert await consume(client, topic) == []
        await make_visible()
    dead = (await client.get(f"/api/v1/topics/{topic}/dead-letters")).json()
    assert len(dead) == 1


async def test_crashed_consumer_message_is_redelivered(client, topic):
    await publish(client, topic, {"n": 1})
    first = (await consume(client, topic))[0]
    await make_visible()
    second = (await consume(client, topic))[0]
    assert second["id"] == first["id"] and second["attempt"] == 2
    assert (await ack(client, first, True)).status_code == 409
    assert (await ack(client, second, True)).json()["status"] == "consumed"


async def test_repeated_crashes_dead_letter(client, topic):
    await publish(client, topic, {"n": 1})
    for _ in range(3):
        assert len(await consume(client, topic)) == 1
        await make_visible()
    assert await consume(client, topic) == []
    assert len((await client.get(f"/api/v1/topics/{topic}/dead-letters")).json()) == 1
