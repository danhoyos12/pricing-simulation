import asyncio, logging, math, random
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from time import monotonic
import httpx

BASE_URL = 'https://api.exchange.coinbase.com'
GRANULARITIES = (60, 300, 900, 3600, 21600, 86400)
RETRY = {408, 429, 500, 502, 503, 504}

def utc(t: int): return datetime.fromtimestamp(t, UTC)

def retry_after(value: str) -> float:
  if not value: return 0.
  try: delay = float(value)
  except ValueError:
    try: delay = (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
    except (ValueError, TypeError, OverflowError): return 0.
  return max(0., delay) if math.isfinite(delay) else 0.

def candles(data, pid: str, g: int, start: int, end: int):
  if not isinstance(data, list): raise ValueError('Expected a candle array')
  now, rows = datetime.now(UTC), {}
  for item in data:
    if not isinstance(item, list) or len(item) != 6: raise ValueError('Invalid candle shape')
    t = item[0]
    if type(t) is not int or t % g: raise ValueError(f'Invalid timestamp {t}')
    if not start <= t < end: continue
    low, high, op, close, vol = values = tuple(map(float, item[1:]))
    if not (all(map(math.isfinite, values)) and 0 <= low <= op <= high and low <= close <= high and vol >= 0):
      raise ValueError(f'Invalid OHLCV at {t}')
    rows[t] = (pid, g, utc(t), *values, now)
  return list(rows.values())

class Coinbase:
  def __init__(self, client: httpx.AsyncClient, rps=8, concurrency=10, attempts=5):
    self.client, self.interval, self.attempts = client, 1/rps, attempts
    self.slots, self.lock = asyncio.Semaphore(concurrency), asyncio.Lock()
    self.next_at = 0.
    self.requests = self.retries = 0

  async def get(self, path, params=None):
    for i in range(self.attempts):
      delay = min(30, 2**i) + random.random()*.25
      try:
        async with self.slots:
          async with self.lock:
            # Another request can extend the shared cooldown while we sleep
            while (wait := self.next_at - monotonic()) > 0: await asyncio.sleep(wait)
            self.next_at = monotonic() + self.interval
          self.requests += 1
          r = await self.client.get(path, params=params)
          if r.status_code == 429:
            delay = max(delay, retry_after(r.headers.get('Retry-After', '')))
            self.next_at = max(self.next_at, monotonic() + delay)
          return r.raise_for_status().json()
      except (httpx.TransportError, httpx.HTTPStatusError) as err:
        if isinstance(err, httpx.HTTPStatusError) and err.response.status_code not in RETRY: raise
        if i+1 == self.attempts: raise
        logging.warning('%s, retrying in %.2fs', err, delay)
      self.retries += 1
      await asyncio.sleep(delay)

  async def products(self):
    data = await self.get('/products')
    if not isinstance(data, list) or not data: raise ValueError('Expected a nonempty product list')
    if any(not isinstance(p, dict) or not p.get('id') for p in data): raise ValueError('Invalid product')
    return list({p['id']: p for p in data}.values())

  async def candles(self, product_id: str, granularity: int, start: int, end: int):
    g = granularity
    if g not in GRANULARITIES or start % g or end % g or not 0 < end-start <= 299*g:
      raise ValueError('Invalid candle window')
    params = dict(granularity=g, start=utc(start).isoformat(), end=utc(end).isoformat())
    return candles(await self.get(f'/products/{product_id}/candles', params), product_id, g, start, end)