from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.core import database

router = APIRouter()


class TopicCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9._-]+$")
    partition_count: int = Field(1, ge=1, le=64)


@router.post("/topics", status_code=201)
async def create_topic(topic: TopicCreate):
    row = await database.pool.fetchrow(
        """INSERT INTO topics (name, partition_count) VALUES ($1, $2)
           ON CONFLICT (name) DO NOTHING
           RETURNING id, name, partition_count""",
        topic.name, topic.partition_count,
    )
    if row is None:
        raise HTTPException(409, "Topic already exists")
    return dict(row)


@router.get("/topics")
async def list_topics():
    rows = await database.pool.fetch(
        "SELECT id, name, partition_count FROM topics ORDER BY name"
    )
    return [dict(r) for r in rows]
