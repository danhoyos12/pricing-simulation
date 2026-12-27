import argparse, asyncio, logging, os, sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
import httpx
from .coinbase import BASE_URL, GRANULARITIES, Coinbase
from .pipeline import Stats, ingest, select_products
from . import storage, osint

log = logging.getLogger(__name__)

def timestamp(value):
  try:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
      dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())
  except ValueError as exc:
    raise argparse.ArgumentTypeError("Use ISO-8601 date/time, e.g. 2024-01-01") from exc

def parse_args(argv=None):
  p = argparse.ArgumentParser(description=__doc__)
  p.add_argument("--db", default=os.getenv("DB_PATH", "market_data.duckdb"))
  p.add_argument("--log-file", default=os.getenv("PROD_EXTRACT_PATH"))
  p.add_argument("--source", nargs="+", choices=("all", "coinbase", *osint.SOURCES), default=["coinbase"],
         help="Sources to ingest; default coinbase for backward compatibility")
  p.add_argument("--osint-overlap-days", type=int, default=None, help="Re-fetch this many days for OSINT revisions")
  p.add_argument("--granularity", type=int, default=86400, choices=GRANULARITIES)
  p.add_argument("--quote", type=str.upper, help="Filter quote currency (USD, EUR, etc.)")
  p.add_argument("--products", nargs="+", type=str.upper, help="Explicit product IDs")
  p.add_argument("--online-only", action="store_true")
  p.add_argument("--lookback-days", type=int, default=15,
         help="Initial incremental history per new product")
  p.add_argument("--start", type=timestamp, help="Manual backfill start, UTC if no offset")
  p.add_argument("--end", type=timestamp, help="Manual backfill end, exclusive")
  p.add_argument("--overlap", type=int, default=1, help="Re-fetch this many completed candles")
  p.add_argument("--rps", type=float, default=8)
  p.add_argument("--concurrency", type=int, default=10)
  p.add_argument("--batch-size", type=int, default=40)
  a = p.parse_args(argv)
  if not (0 < a.rps <= 10 and a.concurrency >= 1 and a.batch_size >= 1
      and a.overlap >= 0 and a.lookback_days >= 1):
    p.error("Require 0 < rps <= 10, positive concurrency/batch/lookback, nonnegative overlap")
  if a.end is not None and a.start is None:
    p.error("--end requires --start")
  if a.osint_overlap_days is not None and a.osint_overlap_days < 0: p.error("--osint-overlap-days must be nonnegative")
  if "all" in a.source and len(a.source) != 1: p.error("--source all cannot be combined with other sources")
  if len(set(a.source)) != len(a.source): p.error("Duplicate sources")
  if a.source == ["all"]: a.source = ["coinbase", *osint.SOURCES]
  if any(s != "coinbase" for s in a.source) and any(t is not None and t % 86400 for t in (a.start, a.end)):
    p.error("OSINT sources require UTC midnight boundaries (YYYY-MM-DD)")
  if a.start is not None and a.end is not None and a.start >= a.end: p.error("Empty backfill window")
  if "coinbase" not in a.source and (a.quote or a.products or a.online_only):
    p.error("Coinbase product filters require the coinbase source")
  return a

async def extract(api, db, args, stats, start, end):
  products = await api.products()
  storage.save_products(db, products)
  ids = select_products(products, args.quote, args.products, args.online_only)
  if args.products and (missing := set(args.products) - set(ids)):
    raise ValueError(f"Requested products missing or excluded by filters: {sorted(missing)}")
  if not ids: raise ValueError("No products match the filters")
  await ingest(api, db, ids, args.granularity, end, stats, explicit_start=start,
               lookback_days=args.lookback_days, overlap=args.overlap, batch_size=args.batch_size)

async def run_coinbase(db, args):
  g, n = args.granularity, args.concurrency
  now = int(datetime.now(timezone.utc).timestamp())
  end = min(now, args.end if args.end is not None else now)//g*g
  start = args.start//g*g if args.start is not None else None
  if start is not None and not 0 <= start < end: raise ValueError("Empty or invalid backfill window")

  mode = 'incremental' if start is None else 'backfill'
  uid, stats, status = str(uuid4()), Stats(), 'failed'
  limits = httpx.Limits(max_connections=n, max_keepalive_connections=n)
  async with httpx.AsyncClient(base_url=BASE_URL, limits=limits, timeout=httpx.Timeout(20, connect=10),
                               headers={'User-Agent': 'market-data-research/2.0'}) as http:
    api = Coinbase(http, args.rps, n)
    storage.start_run(db, uid, mode, g)
    try:
      await extract(api, db, args, stats, start, end)
      status = 'partial' if stats.failed else 'completed'
    finally:
      storage.finish_run(db, uid, status, stats, api)
      log.info('coinbase %s %s %s requests=%d retries=%d', uid, status, stats, api.requests, api.retries)
  return int(bool(stats.failed))

async def run(args):
  # httpx INFO/debug request URLs can contain API credentials.
  logging.getLogger('httpx').setLevel(logging.WARNING)
  logging.getLogger('httpcore').setLevel(logging.WARNING)
  failed = 0
  if args.db != ":memory:": Path(args.db).parent.mkdir(parents=True, exist_ok=True)
  # One DuckDB connection and sequential sources: only one writer.
  with storage.connect(args.db) as db:
    for source in args.source:
      try:
        failed += await (run_coinbase(db, args) if source == "coinbase" else osint.run(db, source, args))
      except Exception as exc:
        if source == "coinbase": log.exception("Coinbase extraction failed")
        else: log.error("%s failed: %s", source, type(exc).__name__)
        failed += 1
  return int(bool(failed))


def main():
  args = parse_args()
  handlers = [logging.StreamHandler()]
  if args.log_file:
    Path(args.log_file).parent.mkdir(parents=True, exist_ok=True)
    handlers.append(logging.FileHandler(args.log_file, encoding='utf-8'))
  logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s', handlers=handlers)
  try: return asyncio.run(run(args))
  except Exception:
    log.exception('Extraction failed')
    return 1

if __name__ == '__main__': sys.exit(main())
