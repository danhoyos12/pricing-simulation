import os
import unittest
from datetime import UTC, date, datetime, timedelta
from io import BytesIO
from unittest.mock import patch

import httpx
from openpyxl import Workbook

from market_data import alfred, cftc, coinmetrics, defillama, osint, pink_sheet, storage
from market_data.provider import SourceError

START = date(2024, 1, 1)
END = date(2024, 2, 1)


def workbook():
  book = Workbook()
  sheet = book.active
  sheet.title = 'Monthly Prices'
  sheet.append(['Title'])
  sheet.append([None, 'Crude oil, Brent', 'Gold', 'Silver'])
  sheet.append([None, 'USD/bbl', 'USD/oz', 'USD/oz'])
  sheet.append(['2024M01', 78, '…', '#VALUE!'])
  sheet.append(['2024M02', 80, 2000, 22])
  buf = BytesIO()
  book.save(buf)
  return buf.getvalue()


class ExpansionTests(unittest.IsolatedAsyncioTestCase):
  async def test_alfred_vintage_boundaries_and_pagination(self):
    def respond(request):
      params = request.url.params
      self.assertEqual(params['observation_end'], '2024-01-31')
      self.assertEqual(params['realtime_start'], '1776-07-04')
      first = params['offset'] == '0'
      row = dict(date=str(START), realtime_start='2024-02-10' if first else '2024-03-12',
                 realtime_end='2024-03-11' if first else '9999-12-31', value='1' if first else '2')
      return httpx.Response(200, json=dict(count=2, observations=[row]))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      rows = await alfred.fetch(http, 'UNRATE', START, END, 'mock')
    src = osint.SOURCES['alfred']
    with storage.connect(':memory:') as db:
      storage.init_observations(db, src.table, src.cols, src.keys)
      storage.commit_observations(db, src.table, src.cols, src.keys, rows)
      def values(t):
        return db.execute('SELECT value FROM alfred.observation_as_of(?)', [t]).fetchall()
      self.assertEqual(values('2024-02-11 05:59:59+00'), [])
      self.assertEqual(values('2024-02-11 06:00:00+00'), [(1,)])
      self.assertEqual(values('2024-03-13 04:59:59+00'), [(1,)])
      self.assertEqual(values('2024-03-13 05:00:00+00'), [(2,)])

  async def test_coinmetrics_token_and_repeat_guard(self):
    def respond(req):
      second = 'next_page_token' in req.url.params
      item = dict(asset='btc', time='2024-01-02' if second else str(START),
                  AdrActCnt='7', TxCnt='6', CapMrktCurUSD=None)
      return httpx.Response(200, json=dict(data=[item], next_page_token=None if second and stop else 'a'))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      stop = True
      rows = await coinmetrics.fetch(http, 'btc', START, END, None)
      self.assertEqual(len(rows), 6)
      self.assertIsNone(rows[-1][-1])
      stop = False
      with self.assertRaises(SourceError):
        await coinmetrics.fetch(http, 'btc', START, END, None)

  async def test_chart_windows(self):
    stamp = int(datetime(2024, 1, 1, tzinfo=UTC).timestamp())
    def respond(req):
      if 'dexs' in req.url.path:
        return httpx.Response(200, json={'totalDataChart': [[stamp, 4], [stamp+31*86400, 9]]})
      return httpx.Response(200, json=[dict(date=str(stamp), tvl=4, totalCirculatingUSD={'peggedUSD': 4})])
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      for metric in defillama.URLS:
        self.assertEqual(await defillama.fetch(http, metric, START, END, None), [(metric, START, 4)])

  def test_workbook_units_missing_and_end_exclusion(self):
    self.assertEqual(pink_sheet.parse(workbook(), START, END), [
      ('Crude oil, Brent', START, 'USD/bbl', 78), ('Gold', START, 'USD/oz', None),
      ('Silver', START, 'USD/oz', None)])

  async def test_cot_incremental_replay_health_and_knowledge_time(self):
    src = osint.SOURCES['cftc']
    item = dict(id='001F', market_and_exchange_names='Wheat', cftc_contract_market_code='001602',
                report_date_as_yyyy_mm_dd=str(START), **dict.fromkeys(cftc.FIELDS, '10'))
    def respond(req):
      self.assertIn(str(START), req.url.params['$where'])
      return httpx.Response(200, json=[item])
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      with storage.connect(':memory:') as db, patch.dict(os.environ, MARKET_START_CFTC_LEGACY_FUTURES=str(START)):
        storage.init_observations(db, src.table, src.cols, src.keys)
        async def ingest(start):
          return await osint.ingest(db, http, 'cftc', src, 'legacy_futures', None, start, END, 90)
        self.assertEqual(await ingest(START), 0)
        self.assertIsNone(storage.osint_watermark(db, 'cftc', 'legacy_futures'))
        cutoff = db.execute('SELECT observed_at FROM cftc.position').fetchone()[0]
        self.assertEqual(await ingest(None), 0)
        item['open_interest_all'] = '20'
        self.assertEqual(await ingest(None), 0)
        self.assertEqual(db.execute('SELECT first_date,last_date,next_start FROM osint_health').fetchone(),
                         (START, START, END))
        self.assertEqual(db.execute('SELECT count(*) FROM cftc.position_history').fetchone(), (2,))
        sql = 'SELECT contract_code,open_interest FROM cftc.position_as_of(?)'
        self.assertEqual(db.execute(sql, [cutoff]).fetchall(), [('001602', 10)])
        self.assertEqual(db.execute(sql, [cutoff-timedelta(seconds=1)]).fetchall(), [])
        self.assertEqual(db.execute('SELECT open_interest FROM cftc.position').fetchone(), (20,))

  async def test_bad_window_does_not_advance_health_or_progress(self):
    src = osint.SOURCES['coinmetrics']
    def respond(req):
      return httpx.Response(200, json=dict(data=[dict(asset='eth', time=str(START))]))
    with storage.connect(':memory:') as db, patch.dict(os.environ, MARKET_START_COINMETRICS_BTC=str(START)):
      storage.init_observations(db, src.table, src.cols, src.keys)
      async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        result = await osint.ingest(db, http, 'coinmetrics', src, 'btc', None, None, END, 0)
      self.assertEqual(result, 1)
      self.assertEqual(db.execute('SELECT latest_status, last_date, next_start FROM osint_health').fetchone(),
                       ('failed', None, None))

  def test_existing_history_seeds_coverage_on_upgrade(self):
    src = osint.SOURCES['fred']
    with storage.connect(':memory:') as db:
      storage.init_observations(db, src.table, src.cols, src.keys)
      row = ('UNRATE', START, 'Unemployment', 'monthly', 'percent', 4)
      storage.commit_observations(db, src.table, src.cols, src.keys, [row])
      storage.init_observations(db, src.table, src.cols, src.keys)
      self.assertEqual(db.execute('SELECT * FROM osint_coverage').fetchall(),
                       [('fred', 'UNRATE', START, START)])

  async def test_alfred_midmonth_overlap_uses_raw_page_offsets(self):
    start = date(2000, 1, 9)
    end = date(2000, 3, 1)
    def respond(request):
      params = request.url.params
      self.assertEqual(params['observation_start'], '2000-02-01')
      day = ['2000-01-01', '2000-02-01', '2000-03-01'][int(params['offset'])]
      row = dict(date=day, realtime_start='2000-04-01', realtime_end='9999-12-31', value='7')
      return httpx.Response(200, json=dict(count=3, observations=[row]))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      for series in osint.SOURCES['alfred'].datasets:
        rows = await alfred.fetch(http, series, start, end, 'mock')
        self.assertEqual([r[1] for r in rows], [date(2000, 2, 1)])
        self.assertEqual(await alfred.fetch(http, series, start, date(2000, 2, 1), 'mock'), [])

  async def test_alfred_rejects_unrelated_dates(self):
    def respond(request):
      return httpx.Response(200, json=dict(count=1, observations=[dict(date='1900-01-01')]))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
      with self.assertRaisesRegex(SourceError, '1900-01-01 outside'):
        await alfred.fetch(http, 'UNRATE', START, END, 'mock')

  async def test_missing_excel_dependency_before_download(self):
    with patch.dict('sys.modules', {'openpyxl': None}):
      with self.assertRaisesRegex(SourceError, 'Missing openpyxl.*pip install'):
        await pink_sheet.fetch(None, 'monthly', START, END, None)
