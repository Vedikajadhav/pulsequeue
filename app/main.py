from fastapi import FastAPI
from contextlib import asynccontextmanager
from app.core.database import init_db, close_db
from app.api.topics import router as topics_router
from app.api.messages import router as messages_router

@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield
    await close_db()

app = FastAPI(
    title="PulseQueue",
    description="Kafka-inspired message queue on PostgreSQL",
    version="2.0.0",
    lifespan=lifespan
)

app.include_router(topics_router, prefix="/api/v1", tags=["Topics"])
app.include_router(messages_router, prefix="/api/v1", tags=["Messages"])

@app.get("/health")
async def health_check():
    return {"status": "ok", "service": "PulseQueue"}
