# TurboCache

**TurboCache** is a high-concurrency **Cache-Aside Proxy & Eviction Engine** implementing O(1) **LRU** and **LFU** eviction policies, TTL expiration, and **Singleflight Request Coalescing** to prevent cache stampedes (thundering herds).

**Live Demo:** https://turbocache-delta.vercel.app

---

## Why I Built This (SDE Systems Architecture)

When a hot cache key expires under heavy traffic, 100 concurrent requests can miss simultaneously and slam the origin database (**Cache Stampede**). TurboCache prevents this:

```text
50 Concurrent Requests (Key: "product:42")
        |
        v
[TurboCache (LRU / LFU + TTL)]
   |-- Cache Hit  --> Return in < 1ms
   |-- Cache Miss --> [Singleflight Coalescer]
                           |-- 1st Request  --> Runs 1 Origin DB Fetch --> Populates Cache
                           |-- 49 Requests  --> Await Shared Future (0 Extra DB Queries!)
```

---

## Tech Stack

- **Backend:** Python 3.12, FastAPI, Asyncio (`Singleflight` task sharing), `threading.RLock`
- **Eviction Algorithms:** O(1) LRU (`OrderedDict`) and O(1) LFU (frequency-bucketed doubly-linked maps)
- **Benchmarks & Tests:** Concurrency & stampede-prevention suite (`tests/test_turbocache.py`, `load_test/benchmark.py`)

---

## Run Locally & Test

```bash
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt

python -m unittest discover -s tests -v
python load_test/benchmark.py
uvicorn app.main:app --reload --port 8006
```
