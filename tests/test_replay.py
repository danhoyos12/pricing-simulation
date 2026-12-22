import asyncio, unittest
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import httpx
from market_data import storage
from market_data.__main__ import parse_args, run
from market_data.coinbase import candles
from market_data.pipeline import schedule

class WindowTests(unittest.TestCase):
  def test_resume(self):
    self.assertEqual(list(schedule(['A','B'], {'A': 180}, 60, 240, 1, 1, None)), [('A',120), ('B',0)])

  def test_invalid_prices(self):
    for price in [float('nan'), -1, 5]:
      with self.assertRaises(ValueError): candles([[0,1,4,2,price,1]], 'A', 60, 0, 60)

  def test_utc_offset(self):
    args = parse_args(['--start','2020-01-01T01:00:00+01:00','--end','2020-01-02'])
    self.assertEqual(args.end - args.start, 86400)

@unittest.skipUnless(find_spec('duckdb'), 'DuckDB not installed')
class ReplayTests(unittest.TestCase):
  def test_cli_replay(self):
    def respond(req):
      if req.url.path == '/products': return httpx.Response(200, json=[dict(id='BTC-USD', status='online')])
      self.assertEqual(req.url.path, '/products/BTC-USD/candles')
      return httpx.Response(200, json=[[0,1,4,2,3,5]])

    client = httpx.AsyncClient
    def mock(**kwargs): return client(**kwargs, transport=httpx.MockTransport(respond), trust_env=False)
    with TemporaryDirectory() as tmp, patch('httpx.AsyncClient', mock):
      path = str(Path(tmp)/'test.duckdb')
      args = parse_args(['--db', path, '--start', '1970-01-01', '--end', '1970-01-02'])
      for _ in range(2): self.assertEqual(asyncio.run(run(args)), 0)
      with storage.connect(path) as db:
        self.assertEqual(db.execute('SELECT count(*) FROM candles').fetchone(), (1,))
        self.assertEqual(db.execute("SELECT count(*) FROM ingestion_runs WHERE status='completed'").fetchone(), (2,))
        self.assertEqual(storage.watermarks(db, 86400), {})

  def test_rollback_after_valid_write(self):
    with storage.connect(':memory:') as db:
      rows = candles([[0,1,4,2,3,5]], 'A', 60, 0, 60)
      with self.assertRaises(Exception): storage.commit_batch(db, rows, [(None, 60, 60)])
      self.assertEqual(db.execute('SELECT count(*) FROM candles').fetchone(), (0,))