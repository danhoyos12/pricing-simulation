import asyncio, os, unittest
from datetime import date, datetime, UTC
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import httpx
from market_data import storage, fred, eia, portwatch, osint
from market_data.__main__ import parse_args, run
from market_data.provider import get_json, SERIES_COLUMNS, SourceError

START, END = date(2020, 1, 1), date(2020, 1, 3)

def port_row(oid=1, day=1):
  return dict(ObjectId=oid, year=2020, month=1, day=day, portid='p1', portname='Test',
              **{k: 1 for k in portwatch.VESSELS+portwatch.CAPACITY})

class AdapterTests(unittest.IsolatedAsyncioTestCase):
  async def test_fred_pagination_and_missing_value(self):
    def respond(req):
      self.assertEqual(req.url.params['observation_end'], '2020-01-02')
      offset = int(req.url.params['offset'])
      return httpx.Response(200, json=dict(count=2, observations=[
        dict(date=f'2020-01-0{offset+1}', value='.' if offset else '1.5')]))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      rows = await fred.fetch(http, 'DFF', START, END, 'secret')
    self.assertEqual([r[-1] for r in rows], [1.5, None])

  async def test_eia_pagination_and_range(self):
    def respond(req):
      self.assertEqual(req.url.params['end'], '2020-01-02')
      offset = int(req.url.params['offset'])
      return httpx.Response(200, json=dict(response=dict(total='2', data=[
        dict(period=f'2020-01-0{1 if offset == 0 else 3}', value='22')])))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      rows = await eia.fetch(http, 'PET.RWTC.D', START, END, 'secret')
    self.assertEqual([(r[1], r[-1]) for r in rows], [(START, 22.)])

  async def test_portwatch_pagination(self):
    def respond(req):
      p = req.url.params
      self.assertIn("date < DATE '2020-01-03'", p['where'])
      if p.get('returnCountOnly'): return httpx.Response(200, json=dict(count=2))
      n = int(p['resultOffset'])+1
      return httpx.Response(200, json=dict(features=[dict(attributes=port_row(n, n))]))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      rows = await portwatch.fetch(http, 'chokepoints', START, END)
    self.assertEqual([r[1] for r in rows], [START, date(2020, 1, 2)])

  async def test_incomplete_page_fails(self):
    async with httpx.AsyncClient(transport=httpx.MockTransport(
      lambda req: httpx.Response(200, json=dict(count=1, observations=[])))) as http:
      with self.assertRaises(SourceError): await fred.fetch(http, 'DFF', START, END, 'secret')

  async def test_http_failure_redacts_credentials(self):
    calls = 0
    def respond(req):
      nonlocal calls
      calls += 1
      return httpx.Response(429, json=dict(error='secret'))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      with patch('market_data.provider.asyncio.sleep'), self.assertLogs(level='WARNING') as logs:
        with self.assertRaisesRegex(SourceError, '^HTTP 429$'):
          await get_json(http, 'https://example.test/', {'api_key': 'secret'}, attempts=2)
    self.assertEqual(calls, 2)
    self.assertNotIn('secret', ' '.join(logs.output))

  async def test_source_user_agents(self):
    seen = set()
    def respond(req):
      host = req.url.host
      seen.add(host)
      if host == 'api.eia.gov':
        if req.headers['user-agent'] != f'python-httpx/{httpx.__version__}':
          return httpx.Response(403, text='Access Denied')
        return httpx.Response(200, json=dict(response=dict(total='0', data=[])))
      self.assertEqual(req.headers['user-agent'], 'market-data-research/2.0')
      if host == 'api.stlouisfed.org':
        return httpx.Response(200, json=dict(count=0, observations=[]))
      return httpx.Response(200, json=dict(count=0))

    client = httpx.AsyncClient
    def mock(**kwargs): return client(**kwargs, transport=httpx.MockTransport(respond), trust_env=False)
    args = parse_args(['--source', 'fred', 'eia', 'portwatch', '--start', str(START), '--end', str(END)])
    with patch('httpx.AsyncClient', mock), patch.dict(os.environ, FRED_API_KEY='mock', EIA_API_KEY='mock'), \
         patch.object(storage, 'init_observations'), patch.object(storage, 'start_osint_run'), \
         patch.object(storage, 'finish_osint_run'), patch.object(storage, 'commit_observations', return_value=0):
      for name in args.source: self.assertEqual(await osint.run(None, name, args), 0)
    self.assertEqual(seen, {'api.eia.gov', 'api.stlouisfed.org', 'services9.arcgis.com'})

class SourceSelectionTests(unittest.TestCase):
  def test_source_selection(self):
    self.assertEqual(parse_args([]).source, ['coinbase'])
    self.assertEqual(parse_args(['--source', 'all']).source, ['coinbase', *osint.SOURCES])
    self.assertEqual(parse_args(['--source', 'fred', 'eia']).source, ['fred', 'eia'])
    with self.assertRaises(SystemExit): parse_args(['--source', 'fred', '--start', '2020-01-01T01:00:00'])

@unittest.skipUnless(find_spec('duckdb'), 'DuckDB not installed')
class OSINTStorageTests(unittest.IsolatedAsyncioTestCase):
  async def test_versions_nulls_rollback_and_manual_state(self):
    table = 'fred.observation'
    keys = ('series_id', 'observation_date')
    row = ('DFF', START, *fred.SERIES['DFF'], 1.5)
    progress = ('fred', 'DFF', END)
    with storage.connect(':memory:') as db:
      storage.init_observations(db, table, SERIES_COLUMNS, keys)
      self.assertEqual(storage.commit_observations(db, table, SERIES_COLUMNS, keys, [row], progress), 1)
      self.assertEqual(storage.commit_observations(db, table, SERIES_COLUMNS, keys, [row], progress), 0)
      changed = (*row[:-1], None)
      self.assertEqual(storage.commit_observations(db, table, SERIES_COLUMNS, keys, [changed]), 1)
      self.assertEqual(db.execute('SELECT value FROM fred.observation').fetchone(), (None,))
      self.assertEqual(db.execute('SELECT count(*) FROM fred.observation_history').fetchone(), (2,))
      with self.assertRaises(ValueError):
        storage.commit_observations(db, table, SERIES_COLUMNS, keys, [row, row], progress)
      with self.assertRaises(Exception):
        storage.commit_observations(db, table, SERIES_COLUMNS, keys, [row], ('fred', None, END))
      self.assertEqual(db.execute('SELECT count(*) FROM fred.observation_history').fetchone(), (2,))
      self.assertEqual(storage.osint_watermark(db, 'fred', 'DFF'), END)

  async def test_window_failure_resume_and_backfill(self):
    from dataclasses import replace
    from datetime import timedelta
    calls = []
    stop = START+timedelta(days=1)
    async def fetch(http, dataset, lo, hi, key):
      calls.append(lo)
      if lo == stop: raise SourceError('mock failure')
      return []
    source = replace(osint.SOURCES['fred'], fetch=fetch, window_days=1)
    with storage.connect(':memory:') as db, patch.object(osint, 'FIRST_DATE', START):
      storage.init_observations(db, source.table, source.cols, source.keys)
      self.assertEqual(await osint.ingest(db, None, 'fred', source, 'DFF', '', None, END, 0), 1)
      self.assertEqual(storage.osint_watermark(db, 'fred', 'DFF'), stop)
      self.assertEqual(calls, [START, stop])
      self.assertEqual(db.execute('SELECT status, windows FROM osint_runs').fetchone(), ('partial', 1))
      async def recover(http, dataset, lo, hi, key):
        calls.append(lo)
        return []
      source = replace(source, fetch=recover)
      self.assertEqual(await osint.ingest(db, None, 'fred', source, 'DFF', '', None, END, 0), 0)
      self.assertEqual(calls[-1], stop)
      self.assertEqual(storage.osint_watermark(db, 'fred', 'DFF'), END)
      self.assertEqual(await osint.ingest(db, None, 'fred', source, 'DFF', '', END, END+timedelta(days=1), 0), 0)
      self.assertEqual(storage.osint_watermark(db, 'fred', 'DFF'), END)

  async def test_all_sources_replay_in_one_file(self):
    from tests.test_expansion import workbook
    from tests.test_global import global_response
    value = 2
    def respond(req):
      extra = global_response(req)
      if extra is not None: return extra
      p = req.url.params
      if req.url.path == '/products':
        return httpx.Response(200, json=[dict(id='BTC-USD', status='online')])
      if req.url.path.endswith('/candles'):
        stamp = int(datetime(2020, 1, 1, tzinfo=UTC).timestamp())
        return httpx.Response(200, json=[[stamp,1,4,2,3,5]])
      if req.url.host == 'api.stlouisfed.org':
        item = dict(date=str(START), value=str(value), realtime_start=str(START), realtime_end='9999-12-31')
        return httpx.Response(200, json=dict(count=1, observations=[item]))
      if req.url.host == 'community-api.coinmetrics.io':
        item = dict(asset=p['assets'], time=str(START), AdrActCnt='1', TxCnt='2', CapMrktCurUSD='3')
        return httpx.Response(200, json=dict(data=[item]))
      if req.url.host.endswith('.llama.fi'):
        stamp = 1577836800
        if 'dexs' in req.url.path:
          return httpx.Response(200, json={'totalDataChart': [[stamp, value]]})
        return httpx.Response(200, json=[dict(date=stamp, tvl=value, totalCirculatingUSD={'peggedUSD': value})])
      if req.url.host == 'publicreporting.cftc.gov':
        return httpx.Response(200, json=[])
      if req.url.host == 'www.worldbank.org':
        return httpx.Response(200, text='https://thedocs.worldbank.org/en/doc/abc/related/CMO-Historical-Data-Monthly.xlsx')
      if req.url.host == 'thedocs.worldbank.org':
        return httpx.Response(200, content=workbook())
      if req.url.host == 'api.eia.gov':
        return httpx.Response(200, json=dict(response=dict(total='1', data=[dict(period=str(START), value='3')])))
      if p.get('returnCountOnly'): return httpx.Response(200, json=dict(count=1))
      return httpx.Response(200, json=dict(features=[dict(attributes=port_row())]))
    client = httpx.AsyncClient
    def mock(**kwargs): return client(**kwargs, transport=httpx.MockTransport(respond), trust_env=False)
    with TemporaryDirectory() as tmp, patch('httpx.AsyncClient', mock), patch.dict(os.environ, FRED_API_KEY='mock', EIA_API_KEY='mock', FIRMS_MAP_KEY='mock'):
      path = str(Path(tmp)/'multi.duckdb')
      args = parse_args(['--db', path, '--source', 'all', '--start', str(START), '--end', str(END)])
      self.assertEqual(await run(args), 0)
      self.assertEqual(await run(args), 0)
      value = 5
      self.assertEqual(await run(args), 0)
      with storage.connect(path) as db:
        self.assertEqual(db.execute('SELECT count(*) FROM candles').fetchone(), (1,))
        self.assertEqual(db.execute('SELECT count(*), min(value) FROM fred.observation').fetchone(), (len(fred.SERIES), 5.))
        self.assertEqual(db.execute('SELECT count(*) FROM fred.observation_history').fetchone(), (2*len(fred.SERIES),))
        self.assertEqual(db.execute('SELECT count(*) FROM eia.observation_history').fetchone(), (len(eia.SERIES),))
        self.assertEqual(db.execute('SELECT count(*) FROM portwatch.chokepoint_daily_history').fetchone(), (1,))
        self.assertEqual(db.execute('SELECT count(*) FROM osint_state').fetchone(), (0,))
        self.assertEqual(db.execute("SELECT count(*) FROM osint_runs WHERE status='completed'").fetchone(), (3*sum(len(src.datasets) for src in osint.SOURCES.values() if not src.snapshot),))

  async def test_source_failure_does_not_stop_other_sources(self):
    def respond(req):
      if req.url.params.get('returnCountOnly'): return httpx.Response(200, json=dict(count=0))
      raise AssertionError('unexpected request')
    client = httpx.AsyncClient
    def mock(**kwargs): return client(**kwargs, transport=httpx.MockTransport(respond), trust_env=False)
    with TemporaryDirectory() as tmp, patch('httpx.AsyncClient', mock), patch.dict(os.environ, FRED_API_KEY=''):
      path = str(Path(tmp)/'partial.duckdb')
      args = parse_args(['--db', path, '--source', 'fred', 'portwatch', '--start', str(START), '--end', str(END)])
      self.assertEqual(await run(args), 1)
      with storage.connect(path) as db:
        self.assertEqual(db.execute("SELECT source, status FROM osint_runs").fetchall(), [('portwatch', 'completed')])

if __name__ == '__main__': unittest.main()
