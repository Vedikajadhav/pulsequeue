import json
import logging
import uuid
import zlib
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from redis.exceptions import RedisError

from app.core import database

router = APIRouter()
log = logging.getLogger(__name__)

MAX_ATTEMPTS = 3


class PublishMessage(BaseModel):
    payload: dict[str, Any]
    idempotency_key: str | None = Field(None, min_length=1, max_length=200)


class ConsumeRequest(BaseModel):
    group_name: str = Field(min_length=1, max_length=100)
    max_messages: int = Field(10, ge=1, le=100)
    visibility_timeout_s: int = Field(30, ge=1, le=3600)


class AckMessage(BaseModel):
    message_id: uuid.UUID
    group_name: str
    receipt: uuid.UUID
    success: bool
    error_reason: str | None = None


async def get_topic(conn, name: str, lock: str = ""):
    topic = await conn.fetchrow(
        f"SELECT id, partition_count FROM topics WHERE name = $1 {lock}", name
    )
    if topic is None:
        raise HTTPException(404, f"Topic '{name}' not found")
    return topic


@router.post("/topics/{topic_name}/publish")
async def publish_message(topic_name: str, message: PublishMessage):
    async with database.pool.acquire() as conn, conn.transaction():
        # FOR SHARE: publishers run in parallel, but not while a group is being created.
        topic = await get_topic(conn, topic_name, "FOR SHARE")
        key = message.idempotency_key
        # crc32 is stable across restarts; Python's hash() is not.
        partition = zlib.crc32((key or str(uuid.uuid4())).encode()) % topic["partition_count"]

        row = await conn.fetchrow(
            """INSERT INTO messages (topic_id, partition_num, payload, idempotency_key)
               VALUES ($1, $2, $3::jsonb, $4)
               ON CONFLICT (topic_id, idempotency_key) DO NOTHING
               RETURNING id, partition_num""",
            topic["id"], partition, json.dumps(message.payload), key,
        )
        if row is None:
            existing = await conn.fetchval(
                "SELECT id FROM messages WHERE topic_id = $1 AND idempotency_key = $2",
                topic["id"], key,
            )
            return {"status": "duplicate", "message_id": existing}

        await conn.execute(
            """INSERT INTO deliveries (group_id, message_id)
               SELECT id, $1 FROM consumer_groups WHERE topic_id = $2""",
            row["id"], topic["id"],
        )
        return {"status": "published", "message_id": row["id"], "partition": row["partition_num"]}


async def get_group_id(topic_name: str, group_name: str) -> uuid.UUID:
    """Cache-aside: group ids never change, so they are safe to cache."""
    cache_key = json.dumps(["group", topic_name, group_name])
    try:
        cached = await database.redis_client.get(cache_key)
        if cached:
            return uuid.UUID(cached)
    except RedisError:
        log.warning("Redis unavailable, reading from PostgreSQL")

    async with database.pool.acquire() as conn, conn.transaction():
        topic = await get_topic(conn, topic_name)
        find = "SELECT id FROM consumer_groups WHERE topic_id = $1 AND group_name = $2"
        group_id = await conn.fetchval(find, topic["id"], group_name)
        if group_id is None:
            await get_topic(conn, topic_name, "FOR UPDATE")
            group_id = await conn.fetchval(find, topic["id"], group_name)
        if group_id is None:
            group_id = await conn.fetchval(
                """INSERT INTO consumer_groups (topic_id, group_name)
                   VALUES ($1, $2) RETURNING id""",
                topic["id"], group_name,
            )
            # A new group starts from the oldest message.
            await conn.execute(
                """INSERT INTO deliveries (group_id, message_id)
                   SELECT $1, id FROM messages WHERE topic_id = $2""",
                group_id, topic["id"],
            )

    try:
        await database.redis_client.set(cache_key, str(group_id), ex=300)
    except RedisError:
        log.warning("Redis unavailable, group id not cached")
    return group_id


@router.post("/topics/{topic_name}/consume")
async def consume_messages(topic_name: str, request: ConsumeRequest):
    group_id = await get_group_id(topic_name, request.group_name)

    async with database.pool.acquire() as conn, conn.transaction():
        # A consumer that crashed on its last attempt never acks: dead-letter it here.
        await conn.execute(
            """UPDATE deliveries
               SET status = 'dead', receipt = NULL, last_error = 'visibility timeout'
               WHERE group_id = $1 AND status = 'processing'
                 AND visible_at <= NOW() AND attempts >= $2""",
            group_id, MAX_ATTEMPTS,
        )
        # SKIP LOCKED: concurrent consumers take different rows instead of waiting.
        rows = await conn.fetch(
            """WITH claim AS (
                   SELECT d.message_id
                   FROM deliveries d JOIN messages m ON m.id = d.message_id
                   WHERE d.group_id = $1
                     AND d.status IN ('pending', 'processing')
                     AND d.visible_at <= NOW()
                   ORDER BY m.seq
                   LIMIT $2
                   FOR UPDATE OF d SKIP LOCKED
               ), updated AS (
                   UPDATE deliveries d
                   SET status = 'processing',
                       attempts = d.attempts + 1,
                       receipt = gen_random_uuid(),
                       visible_at = NOW() + make_interval(secs => $3)
                   FROM claim
                   WHERE d.group_id = $1 AND d.message_id = claim.message_id
                   RETURNING d.message_id, d.receipt, d.attempts
               )
               SELECT u.message_id, u.receipt, u.attempts, m.payload, m.partition_num
               FROM updated u JOIN messages m ON m.id = u.message_id
               ORDER BY m.seq""",
            group_id, request.max_messages, request.visibility_timeout_s,
        )

    messages = [
        {
            "id": r["message_id"],
            "receipt": r["receipt"],
            "attempt": r["attempts"],
            "partition": r["partition_num"],
            "payload": json.loads(r["payload"]),
        }
        for r in rows
    ]
    return {"messages": messages, "count": len(messages)}


@router.post("/messages/ack")
async def acknowledge_message(ack: AckMessage):
    # One UPDATE, so two acks for the same receipt cannot both succeed.
    row = await database.pool.fetchrow(
        """UPDATE deliveries d
           SET status = CASE WHEN $4::boolean THEN 'consumed'
                             WHEN d.attempts >= $5::int THEN 'dead'
                             ELSE 'pending' END,
               visible_at = NOW() + make_interval(secs => power(2, d.attempts)),
               last_error = CASE WHEN $4::boolean THEN NULL ELSE $6::text END,
               receipt = NULL
           FROM consumer_groups g
           WHERE g.id = d.group_id AND g.group_name = $2
             AND d.message_id = $1 AND d.receipt = $3
             AND d.status = 'processing'
           RETURNING d.status, d.attempts""",
        ack.message_id, ack.group_name, ack.receipt,
        ack.success, MAX_ATTEMPTS, ack.error_reason,
    )
    if row is None:
        raise HTTPException(409, "Receipt is stale or unknown")
    return {"status": row["status"], "attempts": row["attempts"]}


@router.get("/topics/{topic_name}/dead-letters")
async def dead_letters(topic_name: str):
    async with database.pool.acquire() as conn:
        topic = await get_topic(conn, topic_name)
        rows = await conn.fetch(
            """SELECT d.message_id, g.group_name, d.attempts, d.last_error
               FROM deliveries d
               JOIN consumer_groups g ON g.id = d.group_id
               WHERE g.topic_id = $1 AND d.status = 'dead'
               ORDER BY g.group_name, d.message_id""",
            topic["id"],
        )
    return [dict(r) for r in rows]
