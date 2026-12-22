import asyncio
from datetime import datetime, timezone
import importlib.util
import unittest
import httpx
from market_data.coinbase import Coinbase
from market_data.pipeline import Stats, ingest, select_products
from market_data import storage
from unittest.mock import patch

class ClientTests(unittest.IsolatedAsyncioTestCase):
  async def test_half_open_window_and_deduplication(self):
    async def handler(request):
      self.assertEqual(request.url.params["granularity"], "60")
      self.assertEqual(request.url.params["start"], "1970-01-01T00:01:00+00:00")
      return httpx.Response(200, json=[
        [180, 1, 4, 2, 3, 5], # end boundary
        [120, 1, 4, 2, 3, 5],
        [60, 1, 4, 2, 3, 5],
        [60, 1, 4, 2, 3, 6], # duplicate
        [0, 1, 4, 2, 3, 5], # before start
      ])
    async with httpx.AsyncClient(base_url="https://example.test",
                  transport=httpx.MockTransport(handler)) as http:
      rows = await Coinbase(http).candles("BTC-USD", 60, 60, 180)
    self.assertEqual(len(rows), 2)
    self.assertEqual({r[2].timestamp() for r in rows}, {60, 120})
    self.assertEqual(next(r for r in rows if r[2].timestamp() == 60)[7], 6)
    self.assertEqual(rows[0][2].tzinfo, timezone.utc)

  async def test_retry_429(self):
    calls = 0
    async def handler(request):
      nonlocal calls
      calls += 1
      if calls == 1:
        return httpx.Response(429, headers={"Retry-After": "0"})
      return httpx.Response(200, json=[{"id": "BTC-USD"}])
    async with httpx.AsyncClient(base_url="https://example.test",
                  transport=httpx.MockTransport(handler)) as http:
      client = Coinbase(http, rps=1000)
      self.assertEqual(await client.products(), [{"id": "BTC-USD"}])
      self.assertEqual((client.requests, client.retries), (2, 1))

  async def test_concurrency_bound(self):
    active = peak = 0
    async def handler(request):
      nonlocal active, peak
      active += 1
      peak = max(peak, active)
      await asyncio.sleep(.015)
      active -= 1
      return httpx.Response(200, json=[])
    async with httpx.AsyncClient(base_url="https://example.test",
                  transport=httpx.MockTransport(handler)) as http:
      client = Coinbase(http, rps=1000, concurrency=2)
      await asyncio.gather(*(client.get("/test") for _ in range(8)))
    self.assertEqual(peak, 2)

  async def test_oversized_request_rejected(self):
    async with httpx.AsyncClient(trust_env=False) as http:
      with self.assertRaises(ValueError):
        await Coinbase(http).candles("BTC-USD", 60, 0, 301 * 60)

class FakeClient:
  def __init__(self, fail=None):
    self.fail = fail
    self.calls = []

  async def candles(self, product, g, start, end):
    self.calls.append((product, start, end))
    if self.fail and self.fail(product, start):
      raise RuntimeError("simulated API failure")
    return []

class PipelineTests(unittest.IsolatedAsyncioTestCase):
  async def test_failed_window_never_skipped_and_other_product_completes(self):
    store = {}
    def commit(db, rows, progress):
      for pid, g, stop in progress: db[pid, g] = stop
    self.enterContext(patch.object(storage, 'commit_batch', commit))
    self.enterContext(patch.object(storage, 'watermarks', lambda db, g: {k: v for (k, n), v in db.items() if n == g}))
    store[("BTC-USD", 60)] = 0
    store[("ETH-USD", 60)] = 0
    boundary = 299 * 60
    end = 700 * 60
    client = FakeClient(lambda p, s: p == "BTC-USD" and s == boundary)
    stats = await ingest(client, store, ["BTC-USD", "ETH-USD"], 60, end,
              Stats(), overlap=0, batch_size=2)
    self.assertEqual(stats.failed, 1)
    self.assertEqual(store["BTC-USD", 60], boundary)
    self.assertEqual(store["ETH-USD", 60], end)
    self.assertFalse(any(p == "BTC-USD" and s > boundary for p, s, _ in client.calls))

    recovery = FakeClient()
    await ingest(recovery, store, ["BTC-USD"], 60, end, Stats(), overlap=0)
    self.assertEqual(recovery.calls[0][1], boundary)
    self.assertEqual(store["BTC-USD", 60], end)

  async def test_manual_backfill_preserves_incremental_state(self):
    store = {}
    store[("BTC-USD", 60)] = 10000
    client = FakeClient()
    await ingest(client, store, ["BTC-USD"], 60, 600, Stats(), explicit_start=0)
    self.assertEqual(client.calls, [("BTC-USD", 0, 600)])
    self.assertEqual(store["BTC-USD", 60], 10000)

  def test_filter_products(self):
    rows = [{"id": "BTC-USD", "quote_currency": "USD",
        "status": "online", "trading_disabled": False},
        {"id": "ETH-EUR", "quote_currency": "EUR", "status": "online"},
        {"id": "OLD-USD", "quote_currency": "USD", "status": "offline"}]
    self.assertEqual(select_products(rows, "USD", online_only=True), ["BTC-USD"])

@unittest.skipUnless(importlib.util.find_spec("duckdb"), "DuckDB not installed")
class DuckDBTests(unittest.TestCase):
  def test_real_upsert_and_state(self):
    now = datetime.now(timezone.utc)
    ts = datetime.fromtimestamp(0, timezone.utc)
    with storage.connect(":memory:") as db:
      storage.save_products(db, [{"id": "BTC-USD", "quote_currency": "USD"}])
      storage.save_products(db, [{"id": "BTC-USD", "quote_currency": "USD", "status": "online"}])
      self.assertEqual(db.execute("SELECT count(*) FROM market_products").fetchone()[0], 1)
      row = ("BTC-USD", 60, ts, 1., 4., 2., 3., 5., now)
      storage.commit_batch(db, [row], [("BTC-USD", 60, 60)])
      changed = (*row[:6], 3.5, *row[7:])
      storage.commit_batch(db, [changed, changed], [("BTC-USD", 60, 120)])
      self.assertEqual(db.execute("SELECT count(*), max(close) FROM candles").fetchone(), (1, 3.5))
      self.assertEqual(storage.watermarks(db, 60), {"BTC-USD": 120})
      # State-only commit for an empty, successfully fetched interval.
      storage.commit_batch(db, [], [("BTC-USD", 60, 180)])
      self.assertEqual(storage.watermarks(db, 60), {"BTC-USD": 180})
      bad = ("BAD-USD", 60, ts, None, 4., 2., 3., 5., now)
      with self.assertRaises(Exception):
        storage.commit_batch(db, [bad], [("BAD-USD", 60, 60)])
      self.assertNotIn("BAD-USD", storage.watermarks(db, 60))

if __name__ == "__main__":
  unittest.main()