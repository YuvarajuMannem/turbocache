"""Thread-safe O(1) LRU/LFU cache with TTL and Singleflight stampede prevention."""

import asyncio
from collections import OrderedDict, defaultdict
from dataclasses import dataclass
import threading
import time
from typing import Any, Awaitable, Callable


@dataclass
class CacheEntry:
    value: Any
    expires_at: float | None
    freq: int = 1

    def is_expired(self, now: float) -> bool:
        return self.expires_at is not None and now >= self.expires_at


class TurboCacheEngine:
    """O(1) LRU and LFU cache engine with singleflight request coalescing."""

    def __init__(self, capacity: int = 128, policy: str = "lru") -> None:
        if capacity < 1:
            raise ValueError("Capacity must be >= 1")
        self.capacity = capacity
        self.policy = policy.lower()
        self._lock = threading.RLock()
        self._lru: OrderedDict[str, CacheEntry] = OrderedDict()
        self._lfu_nodes: dict[str, CacheEntry] = {}
        self._lfu_buckets: dict[int, OrderedDict[str, None]] = defaultdict(OrderedDict)
        self._min_freq = 0

        self._inflight_lock = asyncio.Lock()
        self._inflight: dict[str, asyncio.Task[Any]] = {}

        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.coalesced = 0
        self.origin_fetches = 0

    def configure(self, capacity: int | None = None, policy: str | None = None) -> None:
        with self._lock:
            if capacity is not None:
                self.capacity = max(1, capacity)
            if policy is not None:
                self.policy = policy.lower()
            self.clear()

    def clear(self) -> None:
        with self._lock:
            self._lru.clear()
            self._lfu_nodes.clear()
            self._lfu_buckets.clear()
            self._min_freq = 0
            self.hits = 0
            self.misses = 0
            self.evictions = 0
            self.coalesced = 0
            self.origin_fetches = 0

    def get(self, key: str, now: float | None = None) -> Any | None:
        ts = now if now is not None else time.monotonic()
        with self._lock:
            if self.policy == "lfu":
                entry = self._lfu_nodes.get(key)
                if not entry:
                    self.misses += 1
                    return None
                if entry.is_expired(ts):
                    self._delete_lfu(key)
                    self.misses += 1
                    return None
                self._touch_lfu(key, entry)
                self.hits += 1
                return entry.value

            entry = self._lru.get(key)
            if not entry:
                self.misses += 1
                return None
            if entry.is_expired(ts):
                del self._lru[key]
                self.misses += 1
                return None
            self._lru.move_to_end(key)
            self.hits += 1
            return entry.value

    def set(self, key: str, value: Any, ttl_seconds: float | None = 30.0, now: float | None = None) -> None:
        ts = now if now is not None else time.monotonic()
        expires_at = ts + ttl_seconds if ttl_seconds is not None and ttl_seconds > 0 else None
        with self._lock:
            if self.policy == "lfu":
                if key in self._lfu_nodes:
                    entry = self._lfu_nodes[key]
                    entry.value = value
                    entry.expires_at = expires_at
                    self._touch_lfu(key, entry)
                    return
                if len(self._lfu_nodes) >= self.capacity:
                    evict_key, _ = self._lfu_buckets[self._min_freq].popitem(last=False)
                    del self._lfu_nodes[evict_key]
                    self.evictions += 1
                entry = CacheEntry(value=value, expires_at=expires_at, freq=1)
                self._lfu_nodes[key] = entry
                self._lfu_buckets[1][key] = None
                self._min_freq = 1
                return

            if key in self._lru:
                self._lru[key] = CacheEntry(value=value, expires_at=expires_at)
                self._lru.move_to_end(key)
                return
            if len(self._lru) >= self.capacity:
                self._lru.popitem(last=False)
                self.evictions += 1
            self._lru[key] = CacheEntry(value=value, expires_at=expires_at)

    async def get_or_load_singleflight(
        self,
        key: str,
        loader: Callable[[], Awaitable[Any]],
        ttl_seconds: float | None = 30.0,
        use_singleflight: bool = True,
    ) -> tuple[Any, str]:
        """Fetch from cache, coalescing concurrent misses for the same key into 1 origin call."""
        cached = self.get(key)
        if cached is not None:
            return cached, "hit"

        if not use_singleflight:
            self.origin_fetches += 1
            val = await loader()
            self.set(key, val, ttl_seconds=ttl_seconds)
            return val, "miss-direct"

        async with self._inflight_lock:
            existing = self._inflight.get(key)
            if existing is not None:
                self.coalesced += 1
                leader = False
                task = existing
            else:
                leader = True
                async def _run() -> Any:
                    try:
                        self.origin_fetches += 1
                        val = await loader()
                        self.set(key, val, ttl_seconds=ttl_seconds)
                        return val
                    finally:
                        async with self._inflight_lock:
                            self._inflight.pop(key, None)

                task = asyncio.create_task(_run())
                self._inflight[key] = task

        val = await task
        return val, "miss-leader" if leader else "coalesced"

    def _touch_lfu(self, key: str, entry: CacheEntry) -> None:
        freq = entry.freq
        del self._lfu_buckets[freq][key]
        if not self._lfu_buckets[freq]:
            del self._lfu_buckets[freq]
            if self._min_freq == freq:
                self._min_freq += 1
        entry.freq = freq + 1
        self._lfu_buckets[entry.freq][key] = None

    def _delete_lfu(self, key: str) -> None:
        entry = self._lfu_nodes.pop(key)
        self._lfu_buckets[entry.freq].pop(key, None)
        if not self._lfu_buckets[entry.freq]:
            del self._lfu_buckets[entry.freq]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            size = len(self._lfu_nodes) if self.policy == "lfu" else len(self._lru)
            total = self.hits + self.misses
            return {
                "policy": self.policy,
                "capacity": self.capacity,
                "size": size,
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "coalesced": self.coalesced,
                "origin_fetches": self.origin_fetches,
                "hit_ratio": round(self.hits / total, 3) if total else 0.0,
            }
