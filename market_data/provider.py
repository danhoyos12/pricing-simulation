"""Shared HTTP and normalization helpers for the OSINT adapters."""
import asyncio, logging, math
import httpx
from .coinbase import retry_after, RETRY

SERIES_COLUMNS = dict(series_id='VARCHAR', observation_date='DATE', name='VARCHAR',
                      frequency='VARCHAR', unit='VARCHAR', value='DOUBLE')

class SourceError(RuntimeError): pass

async def get_response(http, url, params, attempts=4):
  # FRED/EIA keys appear in URLs. Never log response bodies, URLs, or raw exceptions.
  for i in range(attempts):
    delay = 2**i
    try:
      response = await http.get(url, params=params)
    except httpx.TransportError:
      error = SourceError('HTTP transport failure')
    else:
      if response.is_success:
        return response
      error = SourceError(f'HTTP {response.status_code}')
      if response.status_code not in RETRY: raise error
      delay = max(delay, retry_after(response.headers.get('Retry-After', '')))
    # Do not retry earlier than a provider's long cooldown.
    if i+1 == attempts or delay > 60: raise error
    logging.warning('OSINT request failed (%s); retrying in %.1fs', error, delay)
    await asyncio.sleep(delay)

def number(value):
  if value is None or value in ('', '.', 'NA', 'N/A', 'W', '-', '--'): return None
  if isinstance(value, bool): raise SourceError('Invalid numeric value')
  value = float(value)
  if not math.isfinite(value): raise SourceError('Nonfinite numeric value')
  return value

def check_page(total, expected, size, offset):
  if total < 0 or (expected is not None and expected != total):
    raise SourceError('Provider row count changed during pagination')
  if offset+size > total or (not size and offset < total):
    raise SourceError('Incomplete or invalid pagination')
  return total


async def get_json(http, url, params, attempts=4, *, kind=dict):
  response = await get_response(http, url, params, attempts)
  try: data = response.json()
  except ValueError: raise SourceError('Invalid JSON response') from None
  if not isinstance(data, kind) or (kind is dict and (data.get('error') not in (None, '') or 'error_code' in data)):
    raise SourceError('Provider returned an error or invalid response')
  return data
