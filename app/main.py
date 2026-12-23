"""FastAPI entrypoint for TurboCache."""

import asyncio
from pathlib import Path
import time

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app.cache_engine import TurboCacheEngine

BASE_DIR = Path(__file__).resolve().parent.parent
FRONTEND_DIR = BASE_DIR / "frontend"

app = FastAPI(title="TurboCache API", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

cache = TurboCacheEngine(capacity=64, policy="lru")

if FRONTEND_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")


class StampedeRequest(BaseModel):
    key: str = Field(default="hot:catalog:item-42")
    concurrency: int = Field(default=40, ge=2, le=200)
    use_singleflight: bool = True
    policy: str = Field(default="lru")


@app.get("/", include_in_schema=False)
async def index() -> FileResponse:
    return FileResponse(FRONTEND_DIR / "index.html")


@app.get("/api/health")
async def health() -> dict[str, object]:
    return {"status": "ok", "service": "TurboCache", "stats": cache.stats()}


@app.post("/api/simulate-stampede")
async def simulate_stampede(req: StampedeRequest) -> dict[str, object]:
    cache.configure(capacity=64, policy=req.policy)

    async def slow_origin_db() -> dict[str, object]:
        await asyncio.sleep(0.05)  # 50ms simulated DB query
        return {"key": req.key, "price": 299.0, "stock": 18}

    t0 = time.perf_counter()
    outcomes = await asyncio.gather(
        *[
            cache.get_or_load_singleflight(
                req.key,
                slow_origin_db,
                ttl_seconds=30.0,
                use_singleflight=req.use_singleflight,
            )
            for _ in range(req.concurrency)
        ]
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    stats = cache.stats()
    return {
        "concurrency": req.concurrency,
        "use_singleflight": req.use_singleflight,
        "total_elapsed_ms": elapsed_ms,
        "sample_outcome": outcomes[0][0],
        "stats": stats,
    }
