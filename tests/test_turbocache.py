"""Unit & stampede concurrency tests for TurboCache."""

import asyncio
import unittest

from app.cache_engine import TurboCacheEngine


class TestTurboCache(unittest.TestCase):
    def test_lru_and_lfu_eviction_and_ttl(self) -> None:
        lru = TurboCacheEngine(capacity=2, policy="lru")
        lru.set("a", 1, ttl_seconds=10, now=100.0)
        lru.set("b", 2, ttl_seconds=10, now=100.0)
        self.assertEqual(lru.get("a", now=101.0), 1)  # 'a' becomes MRU; 'b' is LRU
        lru.set("c", 3, ttl_seconds=10, now=102.0)  # evicts 'b'
        self.assertIsNone(lru.get("b", now=103.0))
        self.assertIsNone(lru.get("a", now=115.0))  # TTL expired

        lfu = TurboCacheEngine(capacity=2, policy="lfu")
        lfu.set("x", 10, ttl_seconds=None)
        lfu.set("y", 20, ttl_seconds=None)
        lfu.get("x")
        lfu.get("x")  # x freq=3, y freq=1
        lfu.set("z", 30, ttl_seconds=None)  # evicts y
        self.assertIsNone(lfu.get("y"))
        self.assertEqual(lfu.get("x"), 10)

    def test_singleflight_prevents_stampede(self) -> None:
        async def run() -> None:
            cache = TurboCacheEngine(capacity=10, policy="lru")
            calls = 0

            async def db_load() -> str:
                nonlocal calls
                calls += 1
                await asyncio.sleep(0.03)
                return "hot-value"

            res = await asyncio.gather(
                *[cache.get_or_load_singleflight("hot", db_load) for _ in range(30)]
            )
            self.assertEqual(calls, 1)
            self.assertEqual(cache.stats()["coalesced"], 29)
            self.assertTrue(all(v == "hot-value" for v, _ in res))

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
