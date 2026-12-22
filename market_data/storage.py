import json
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
import pandas as pd

KEY = ['product_id', 'granularity', 'time']
COLUMNS = KEY + ['low', 'high', 'open', 'close', 'volume', 'last_updated']

@contextmanager
def connect(path):
  import duckdb
  with duckdb.connect(str(path)) as db:
    db.execute("SET TimeZone = 'UTC'")
    db.execute(Path(__file__).with_name('schema.sql').read_text())
    yield db

def upsert(db, table: str, frame: pd.DataFrame):
  # Table names are internal constants - explicit registration avoids frame lookup
  db.register('_batch', frame)
  try: db.execute(f"INSERT OR REPLACE INTO {table} BY NAME SELECT * FROM _batch")
  finally: db.unregister('_batch')

def save_products(db, products):
  now = datetime.now(UTC)
  cols = ['id', 'base_currency', 'quote_currency', 'status', 'trading_disabled']
  rows = [(*(p.get(k) for k in cols), json.dumps(p), now) for p in products]
  if rows: upsert(db, 'market_products', pd.DataFrame(rows, columns=cols + ['raw_json', 'last_updated']))

def watermarks(db, g: int):
  return dict(db.execute("SELECT product_id, next_start FROM ingestion_state WHERE granularity = ?", [g]).fetchall())

def commit_batch(db, rows, progress):
  db.execute("BEGIN TRANSACTION")
  try:
    if rows: upsert(db, 'candles', pd.DataFrame(rows, columns=COLUMNS).drop_duplicates(KEY, keep='last'))
    if progress:
      frame = pd.DataFrame(progress, columns=['product_id', 'granularity', 'next_start'])
      db.register('_progress', frame)
      try:
        db.execute("""
          INSERT INTO ingestion_state
          SELECT product_id, granularity, max(next_start), now() FROM _progress GROUP BY product_id, granularity
          ON CONFLICT (product_id, granularity) DO UPDATE SET
            next_start = greatest(ingestion_state.next_start, excluded.next_start), last_updated = excluded.last_updated
        """)
      finally: db.unregister('_progress')
    db.execute("COMMIT")
  except BaseException:
    db.execute("ROLLBACK")
    raise

def start_run(db, uid, mode, g):
  db.execute("""INSERT INTO ingestion_runs (run_id, started_at, mode, granularity, status)
                VALUES (?, now(), ?, ?, 'running')""", [uid, mode, g])

def finish_run(db, uid, status, stats, api):
  db.execute("""UPDATE ingestion_runs SET finished_at=now(), status=?, products=?, windows=?, candle_rows=?,
                failed_products=?, http_requests=?, retries=? WHERE run_id=?""",
             [status, stats.products, stats.windows, stats.rows, stats.failed, api.requests, api.retries, uid])