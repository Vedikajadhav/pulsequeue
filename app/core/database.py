import os

import asyncpg
import redis.asyncio as aioredis
from dotenv import load_dotenv

load_dotenv()

SCHEMA = """
CREATE TABLE IF NOT EXISTS topics (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT UNIQUE NOT NULL,
    partition_count INTEGER NOT NULL DEFAULT 1 CHECK (partition_count > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    seq BIGSERIAL,
    topic_id UUID NOT NULL REFERENCES topics(id),
    partition_num INTEGER NOT NULL,
    payload JSONB NOT NULL,
    idempotency_key TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (topic_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS consumer_groups (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic_id UUID NOT NULL REFERENCES topics(id),
    group_name TEXT NOT NULL,
    UNIQUE (topic_id, group_name)
);

-- One row per (group, message): each group tracks its own progress.
CREATE TABLE IF NOT EXISTS deliveries (
    group_id UUID NOT NULL REFERENCES consumer_groups(id),
    message_id UUID NOT NULL REFERENCES messages(id),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'consumed', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0,
    visible_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    receipt UUID,
    last_error TEXT,
    PRIMARY KEY (group_id, message_id)
);

CREATE INDEX IF NOT EXISTS deliveries_claimable
    ON deliveries (group_id, visible_at)
    WHERE status IN ('pending', 'processing');
"""

pool: asyncpg.Pool | None = None
redis_client: aioredis.Redis | None = None


async def init_db() -> None:
    global pool, redis_client
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"])
    async with pool.acquire() as conn, conn.transaction():
        # Stops two app instances from creating the schema at the same time.
        await conn.execute("SELECT pg_advisory_xact_lock(727001)")
        await conn.execute(SCHEMA)
    redis_client = aioredis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379"), decode_responses=True
    )


async def close_db() -> None:
    if pool:
        await pool.close()
    if redis_client:
        await redis_client.aclose()
