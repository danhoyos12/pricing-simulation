import asyncio, logging
from collections import deque
from dataclasses import dataclass
from . import storage

@dataclass
class Stats:
  products: int = 0
  windows: int = 0
  rows: int = 0
  failed: int = 0

def select_products(products, quote=None, ids=None, online_only=False):
  wanted = set(ids or ())
  return [p['id'] for p in products if (not quote or p.get('quote_currency') == quote)
          and (not wanted or p['id'] in wanted)
          and (not online_only or p.get('status') == 'online' and not p.get('trading_disabled'))]

def schedule(products, marks, g, end, days, overlap, start):
  for pid in products:
    t = start
    if t is None: t = marks[pid] - overlap*g if pid in marks else (end - days*86400)//g*g
    if t < end: yield pid, max(0, t)

# a field page stops that product, never advancing across the failure
# this should provide a good retry point based on refetch logic hinging on watermark
# research if there's a better way to handle this  while queue:
async def ingest(api, db, products, g: int, end: int, stats: Stats, *,
                 lookback_days=15, explicit_start=None, overlap=1, batch_size=40):
  if batch_size < 1: raise ValueError('batch_size must be positive')
  stats.products = len(products)
  incremental = explicit_start is None
  marks = storage.watermarks(db, g) if incremental else {}
  queue = deque(schedule(products, marks, g, end, lookback_days, overlap, explicit_start))
    jobs = []
    for _ in range(min(batch_size, len(queue))):
      pid, t = queue.popleft()
      jobs.append((pid, t, min(t + 299*g, end)))
    results = await asyncio.gather(*(api.candles(pid, g, t, stop) for pid, t, stop in jobs), return_exceptions=True)
    rows, done = [], []
    for (pid, t, stop), result in zip(jobs, results, strict=True):
      if isinstance(result, asyncio.CancelledError): raise result
      if isinstance(result, Exception):
        stats.failed += 1
        logging.error('%s [%d, %d) failed: %s', pid, t, stop, result)
        continue
      rows.extend(result)
      done.append((pid, g, stop))
      if stop < end: queue.append((pid, stop))
    if rows or (incremental and done): storage.commit_batch(db, rows, done if incremental else [])
    stats.windows += len(done)
    stats.rows += len(rows)
    logging.info('%s pending=%d', stats, len(queue))
  return stats
