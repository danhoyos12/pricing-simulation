"""Bounded, revision-aware ingestion for date-grained public data."""
import logging, os
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Callable
from uuid import uuid4
import httpx
from . import storage, fred, eia, portwatch, alfred, coinmetrics, defillama, cftc, pink_sheet
from . import gdelt, ofac, comtrade, usda, usgs, noaa, firms, copernicus
from .provider import SERIES_COLUMNS, SourceError

FIRST_DATE = date(2019, 1, 1)

@dataclass(frozen=True)
class Source:
  table: str
  cols: dict
  keys: tuple
  datasets: tuple
  fetch: Callable
  key_env: str | None = None
  window_days: int = 3660
  first_date: date | None = None
  refresh_history: bool = False
  initial_days: int | None = None
  overlap_days: int = 90
  lag_days: int = 0
  snapshot: bool = False

  def start_date(self, dataset):
    setting = f'MARKET_START_{self.table.split(".")[0]}_{dataset}'.upper().replace('.', '_')
    if setting in os.environ: return date.fromisoformat(os.environ[setting])
    if self.initial_days: return datetime.now(UTC).date() - timedelta(days=self.initial_days)
    return self.first_date or FIRST_DATE

# Adapters only fetch/normalize; the same pipeline handles dates, history and persistence.
SOURCES = {
  'fred': Source('fred.observation', SERIES_COLUMNS, ('series_id', 'observation_date'),
                 tuple(fred.SERIES), fred.fetch, 'FRED_API_KEY'),
  'eia': Source('eia.observation', SERIES_COLUMNS, ('series_id', 'observation_date'),
                tuple(eia.SERIES), eia.fetch, 'EIA_API_KEY'),
  'portwatch': Source('portwatch.chokepoint_daily', portwatch.COLUMNS, ('portid', 'observation_date'),
                      ('chokepoints',), portwatch.fetch, window_days=90),
  'alfred': Source('alfred.observation', alfred.COLUMNS, ('series_id', 'observation_date', 'realtime_start'),
                   ('CPIAUCSL', 'UNRATE', 'M2SL'), alfred.fetch, 'FRED_API_KEY',
                   first_date=date(1990, 1, 1), refresh_history=True),
  'coinmetrics': Source('coinmetrics.asset_metric', coinmetrics.COLUMNS, ('asset', 'observation_date', 'metric'),
                        ('btc', 'eth'), coinmetrics.fetch, first_date=date(2009, 1, 1)),
  'defillama': Source('defillama.daily', defillama.COLUMNS, ('metric', 'observation_date'),
                      tuple(defillama.URLS), defillama.fetch, window_days=100000, first_date=date(2014, 1, 1)),
  'cftc': Source('cftc.position', cftc.COLUMNS, ('contract_code', 'report_date'),
                 ('legacy_futures',), cftc.fetch, window_days=180, first_date=date(2006, 1, 1)),
  'pink_sheet': Source('pink_sheet.price', pink_sheet.COLUMNS, ('commodity', 'observation_date'),
                       ('monthly',), pink_sheet.fetch, window_days=100000,
                       first_date=date(1960, 1, 1), refresh_history=True),
  'gdelt': Source('gdelt.event', gdelt.COLUMNS, ('event_id',), ('risk',), gdelt.fetch,
                  window_days=1, initial_days=3, overlap_days=1),
  'ofac': Source('ofac.entity', ofac.COLUMNS, ('entity_id',), ('sdn',), ofac.fetch, snapshot=True),
  'comtrade': Source('comtrade.trade_flow', comtrade.COLUMNS, ('reporter','period','partner','commodity','flow'),
                     ('us_world',), comtrade.fetch, first_date=date(2020,1,1), refresh_history=True),
  'usda': Source('usda.grain', usda.COLUMNS, ('commodity','market_year','country','attribute_id'),
                 ('grains',), usda.fetch, window_days=100000, first_date=date(2000,1,1), refresh_history=True),
  'usgs': Source('usgs.earthquake', usgs.COLUMNS, ('event_id',), ('earthquakes',), usgs.fetch,
                 window_days=90, initial_days=365, overlap_days=7),
  'noaa': Source('noaa.daily', noaa.COLUMNS, ('station','observation_date'),
                 ('USW00012960','USW00014933'), noaa.fetch, window_days=365, initial_days=365),
  'firms': Source('firms.detection', firms.COLUMNS, ('satellite','acquired_at','latitude','longitude'),
                  ('gulf',), firms.fetch, window_days=6, initial_days=6, overlap_days=2),
  'copernicus': Source('copernicus.daily', copernicus.COLUMNS, ('model','observation_date'),
                       ('era5','era5_land'), copernicus.fetch, window_days=365, initial_days=375, lag_days=10),
}

def day(t): return datetime.fromtimestamp(t, UTC).date()

def windows(start, end, days):
  while start < end:
    stop = min(start + timedelta(days=days), end)
    yield start, stop
    start = stop

async def ingest(db, http, name, source, dataset, key, start, end, overlap):
  mode = 'incremental' if start is None else 'backfill'
  uid, completed, fetched, changed, status = str(uuid4()), 0, 0, 0, 'failed'
  storage.start_osint_run(db, uid, name, dataset, mode)
  try:
    if source.snapshot:
      start = end - timedelta(days=1)
    elif start is None:
      mark = storage.osint_watermark(db, name, dataset)
      start = source.start_date(dataset)
      if mark and not source.refresh_history:
        resume = mark-timedelta(days=overlap)
        # Rolling first-run defaults must never jump over a missed interval.
        start = min(mark, max(start, resume)) if source.initial_days else max(start, resume)
    for lo, hi in windows(start, end, source.window_days):
      rows = await source.fetch(http, dataset, lo, hi, key)
      if any(not lo <= r[1] < hi for r in rows): raise SourceError('Observation outside requested window')
      count = len(rows)
      fetched += count
      if source.snapshot:
        if len({r[0] for r in rows}) != count: raise SourceError('Duplicate SDN identifier')
        rows = ofac.reconcile(db, rows, lo)
      new = storage.commit_observations(db, source.table, source.cols, source.keys, rows,
                                        (name, dataset, hi) if mode == 'incremental' else None,
                                        coverage=(name, dataset))
      completed += 1
      changed += new
      logging.info('%s/%s [%s, %s) fetched=%d new_versions=%d', name, dataset, lo, hi, count, new)
    status = 'completed'
  except Exception as exc:
    status = 'partial' if completed else 'failed'
    # Only our sanitized errors are printed. HTTP exceptions can contain keys.
    logging.error('%s/%s failed: %s', name, dataset, str(exc) if isinstance(exc, SourceError) else type(exc).__name__)
  finally:
    storage.finish_osint_run(db, uid, status, completed, fetched, changed)
  return int(status != 'completed')

async def run(db, name, args):
  source = SOURCES[name]
  key = os.getenv(source.key_env) if source.key_env else None
  if name == 'firms': key = os.getenv('FIRMS_MAP_KEY')
  if source.key_env and not key:
    logging.error('%s missing; skipping %s', source.key_env, name)
    return 1
  # Exclude today's potentially incomplete observations, matching completed candle semantics.
  today = datetime.now(UTC).date()
  start = day(args.start) if args.start is not None else None
  end = min(today, day(args.end)) if args.end is not None else today
  if source.snapshot:
    if start is not None:
      logging.warning('OFAC provides only the current snapshot, skipping historical request')
      return 0
    end = today + timedelta(days=1)
  elif start is None:
    end -= timedelta(days=source.lag_days)
  if start is not None and start >= end: raise SourceError('Empty OSINT backfill window')
  storage.init_observations(db, source.table, source.cols, source.keys)
  if source.snapshot: ofac.init_changes(db)
  if name == "gdelt": gdelt.init_summary(db)
  failed = 0
  # EIA rejects our custom User-Agent; retain HTTPX's standard client identity.
  headers = {} if name == 'eia' else {'User-Agent': 'market-data-research/2.0'}
  async with httpx.AsyncClient(timeout=httpx.Timeout(60, connect=10), headers=headers, follow_redirects=(name == 'ofac')) as http:
    for dataset in source.datasets:
      overlap = source.overlap_days if args.osint_overlap_days is None else args.osint_overlap_days
      failed += await ingest(db, http, name, source, dataset, key, start, end, overlap)
  return int(bool(failed))
