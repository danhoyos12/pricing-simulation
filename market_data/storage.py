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

def init_observations(db, table, cols, keys):
  schema = table.split('.')[0]
  fields = ', '.join(f'{k} {v}' + (' NOT NULL' if k in keys else '') for k, v in cols.items())
  key_sql = ', '.join(keys)
  db.execute(f'CREATE SCHEMA IF NOT EXISTS {schema}')
  db.execute(f'''CREATE TABLE IF NOT EXISTS {table}_history (
    {fields}, observed_at TIMESTAMPTZ NOT NULL, PRIMARY KEY ({key_sql}, observed_at))''')
  db.execute(f'''CREATE OR REPLACE VIEW {table} AS SELECT * FROM {table}_history
    QUALIFY row_number() OVER (PARTITION BY {key_sql} ORDER BY observed_at DESC) = 1''')

  # Populate coverage on upgrade from the original three OSINT adapters.
  if schema in ('fred', 'eia', 'portwatch'):
    dataset = "'chokepoints'" if schema == 'portwatch' else 'series_id'
    db.execute(f'''INSERT INTO osint_coverage
      SELECT ?, {dataset}, min(observation_date), max(observation_date)
      FROM {table}_history GROUP BY 2 ON CONFLICT DO NOTHING''', [schema])

  # Resolve revisions only after filtering by knowledge time. ALFRED supplies
  # calendar dates, so allow a full US Central day for public dissemination.
  if table == 'alfred.observation':
    db.execute(f'''CREATE OR REPLACE MACRO {table}_as_of(cutoff) AS TABLE
      SELECT series_id, observation_date, realtime_start, value, NULL::TIMESTAMPTZ AS published_at,
             timezone('America/Chicago', (realtime_start + 1)::TIMESTAMP) AS available_at
      FROM {table}
      WHERE realtime_start < timezone('America/Chicago', cutoff::TIMESTAMPTZ)::DATE
        AND realtime_end >= timezone('America/Chicago', cutoff::TIMESTAMPTZ)::DATE - 1
      QUALIFY row_number() OVER (PARTITION BY series_id, observation_date
                                 ORDER BY realtime_start DESC) = 1''')
  else:
    db.execute(f'''CREATE OR REPLACE MACRO {table}_as_of(cutoff) AS TABLE
      SELECT *, NULL::TIMESTAMPTZ AS published_at, observed_at AS available_at FROM {table}_history
      WHERE observed_at <= cutoff::TIMESTAMPTZ
      QUALIFY row_number() OVER (PARTITION BY {key_sql} ORDER BY observed_at DESC) = 1''')


def osint_watermark(db, source, dataset):
  row = db.execute('SELECT next_start FROM osint_state WHERE source=? AND dataset=?', [source, dataset]).fetchone()
  return row[0] if row else None


def commit_observations(db, table, cols, keys, rows, progress=None, *, coverage=None):
  # The entire normalized window must be valid before advancing its watermark.
  pos = [list(cols).index(k) for k in keys]
  unique = {tuple(r[i] for i in pos) for r in rows}
  if len(unique) != len(rows) or any(None in k or '' in k for k in unique):
    raise ValueError('Duplicate or missing OSINT business key')
  db.execute('BEGIN TRANSACTION')
  try:
    changed = 0
    if rows:
      db.execute(f'CREATE TEMP TABLE _osint_stage AS SELECT * FROM {table}_history WHERE FALSE')
      db.register('_osint_batch', pd.DataFrame(rows, columns=list(cols)))
      try: db.execute('INSERT INTO _osint_stage BY NAME SELECT *, now() AS observed_at FROM _osint_batch')
      finally: db.unregister('_osint_batch')
      diff = ' OR '.join(f's.{k} IS DISTINCT FROM t.{k}' for k in cols if k not in keys)
      key_sql = ', '.join(keys)
      changed = db.execute(f'''INSERT INTO {table}_history
        SELECT s.* FROM _osint_stage s LEFT JOIN {table} t USING ({key_sql})
        WHERE t.observed_at IS NULL OR {diff}''').fetchone()[0]
      if coverage:
        day = list(cols)[1]
        db.execute(f'''INSERT INTO osint_coverage
          SELECT ?, ?, min({day}), max({day}) FROM _osint_stage
          ON CONFLICT (source, dataset) DO UPDATE SET
            first_date=least(osint_coverage.first_date, excluded.first_date),
            last_date=greatest(osint_coverage.last_date, excluded.last_date)''', coverage)
      db.execute('DROP TABLE _osint_stage')
    if progress:
      db.execute('''INSERT INTO osint_state VALUES (?, ?, ?, now())
        ON CONFLICT (source, dataset) DO UPDATE SET
          next_start=greatest(osint_state.next_start, excluded.next_start), last_updated=excluded.last_updated''', progress)
    db.execute('COMMIT')
  except BaseException:
    db.execute('ROLLBACK')
    raise
  return changed


def start_osint_run(db, uid, source, dataset, mode):
  db.execute('''INSERT INTO osint_runs (run_id, source, dataset, started_at, mode, status)
                VALUES (?, ?, ?, now(), ?, 'running')''', [uid, source, dataset, mode])


def finish_osint_run(db, uid, status, windows, fetched, changed):
  db.execute('''UPDATE osint_runs SET finished_at=now(), status=?, windows=?, fetched_rows=?, new_versions=?
                WHERE run_id=?''', [status, windows, fetched, changed, uid])
