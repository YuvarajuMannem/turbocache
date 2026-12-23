"""Benchmark comparing TurboCache singleflight vs direct DB stampede."""

import asyncio
import json
import time

from app.cache_engine import TurboCacheEngine


async def run_benchmark(concurrency: int = 100) -> dict[str, object]:
    async def origin() -> int:
        await asyncio.sleep(0.02)
        return 42

    c_sf = TurboCacheEngine(capacity=128, policy="lru")
    t0 = time.perf_counter()
    await asyncio.gather(*[c_sf.get_or_load_singleflight("k", origin, use_singleflight=True) for _ in range(concurrency)])
    sf_ms = round((time.perf_counter() - t0) * 1000, 2)

    c_no = TurboCacheEngine(capacity=128, policy="lru")
    t1 = time.perf_counter()
    await asyncio.gather(*[c_no.get_or_load_singleflight("k", origin, use_singleflight=False) for _ in range(concurrency)])
    no_ms = round((time.perf_counter() - t1) * 1000, 2)

    return {
        "concurrency": concurrency,
        "singleflight_db_fetches": c_sf.stats()["origin_fetches"],
        "without_singleflight_db_fetches": c_no.stats()["origin_fetches"],
        "singleflight_elapsed_ms": sf_ms,
        "without_singleflight_elapsed_ms": no_ms,
    }


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run_benchmark()), indent=2))
