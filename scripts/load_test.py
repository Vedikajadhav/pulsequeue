"""Measure publish throughput. Start the API first, then: python scripts/load_test.py"""
import asyncio
import time
import uuid

import httpx

BASE = "http://localhost:8001/api/v1"
TOTAL, CONCURRENCY = 2000, 50


async def main():
    topic = f"load-{uuid.uuid4().hex[:8]}"
    async with httpx.AsyncClient(base_url=BASE, timeout=30) as client:
        (await client.post("/topics", json={"name": topic})).raise_for_status()
        limit, latencies = asyncio.Semaphore(CONCURRENCY), []

        async def publish(n):
            async with limit:
                start = time.perf_counter()
                r = await client.post(f"/topics/{topic}/publish", json={"payload": {"n": n}})
                r.raise_for_status()
                latencies.append(time.perf_counter() - start)

        start = time.perf_counter()
        await asyncio.gather(*[publish(n) for n in range(TOTAL)])
        elapsed = time.perf_counter() - start

    latencies.sort()
    print(f"{TOTAL / elapsed:.0f} msg/s, "
          f"p50 {latencies[TOTAL // 2] * 1000:.1f} ms, "
          f"p95 {latencies[int(TOTAL * 0.95)] * 1000:.1f} ms")


asyncio.run(main())
