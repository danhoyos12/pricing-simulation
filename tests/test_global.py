import io
import unittest
import zipfile
from datetime import date, timedelta
from unittest.mock import patch
import httpx
from market_data import osint, storage, firms, usgs, gdelt, comtrade, copernicus
from market_data.__main__ import parse_args
from market_data.provider import SourceError

START = date(2020, 1, 1)
END = START + timedelta(days=2)


def archive(text):
  buf = io.BytesIO()
  with zipfile.ZipFile(buf, 'w') as z: z.writestr('data.csv', text)
  return httpx.Response(200, content=buf.getvalue())


def global_response(req):
  host, p = req.url.host, req.url.params
  if host == 'data.gdeltproject.org':
    day = req.url.path.split('/')[-1][:8]
    r = ['']*58
    for i, v in {0:day, 1:'20190101', 26:'190', 28:'19', 31:'3', 34:'-5', 56:day}.items(): r[i] = v
    return archive('\t'.join(r)+'\n')
  if host == 'comtradeapi.un.org':
    r = dict(period='2020', reporterCode=842, partnerCode=0, cmdCode='2709', flowCode='M',
             classificationCode='H6', primaryValue=1234, netWgt=None)
    return httpx.Response(200, json=dict(count=1, data=[r], error=''))
  if host == 'apps.fas.usda.gov':
    return archive('Commodity_Code,Commodity_Description,Country_Code,Market_Year,Attribute_ID,Attribute_Description,Unit_Description,Value\n0410000,Wheat,US,2020,028,Production,1000 MT,100\n')
  if host == 'earthquake.usgs.gov':
    features = [dict(id=str(t), properties=dict(time=t, mag=5, place='Test', tsunami=0),
                     geometry=dict(coordinates=[-120, 40, 3])) for t in (1577836800000, 1578009600000)]
    return httpx.Response(200, json=dict(features=features))
  if host == 'www.ncei.noaa.gov':
    return httpx.Response(200, json=[dict(STATION=p['stations'], DATE='2020-01-01', TMAX='12.1')])
  if host == 'firms.modaps.eosdis.nasa.gov':
    return httpx.Response(200, text='latitude,longitude,acq_date,acq_time,satellite,confidence,frp\n29,-90,2020-01-01,0130,N20,nominal,23\n40,-90,2020-01-01,0230,N20,high,55\n')
  if host == 'archive-api.open-meteo.com':
    daily = dict(time=['2020-01-01','2020-01-02'], temperature_2m_mean=[1,2], precipitation_sum=[0,1])
    return httpx.Response(200, json=dict(latitude=41.6,longitude=-93.6,daily=daily))


class GlobalTests(unittest.IsolatedAsyncioTestCase):
  async def test_snapshot_lifecycle_and_truncation(self):
    names = {i: str(i) for i in range(20)}
    def respond(req):
      lines = [','.join([str(i),name]+['-0-']*10) for i,name in names.items()]
      return httpx.Response(200, text='\r\n'.join(lines)+'\r\n\x1a')
    client = httpx.AsyncClient
    def mock(**kw): return client(**kw, transport=httpx.MockTransport(respond))
    with storage.connect(':memory:') as db, patch('httpx.AsyncClient', mock):
      async def ingest():
        return await osint.run(db, 'ofac', parse_args(['--source','ofac']))
      self.assertEqual(await ingest(), 0)
      self.assertEqual(await ingest(), 0)
      self.assertEqual(db.execute('SELECT count(*) FROM ofac.entity_history').fetchone(), (20,))
      names.pop(3)
      names[1] = 'Revised'
      self.assertEqual(await ingest(), 0)
      names[3] = 'Returned'
      self.assertEqual(await ingest(), 0)
      changes = db.execute('SELECT change_type FROM ofac.change_event WHERE entity_id=3 ORDER BY observed_at').fetchall()
      self.assertEqual(changes, [('first_seen',),('removed',),('relisted',)])
      names.clear()
      names[1] = 'Incomplete'
      self.assertEqual(await ingest(), 1)
      self.assertEqual(db.execute('SELECT count(*) FROM ofac.entity WHERE active').fetchone(), (20,))

  async def test_discovery_time_earthquake_end_and_firms_region(self):
    async with httpx.AsyncClient(transport=httpx.MockTransport(global_response)) as http:
      row, = await gdelt.fetch(http, 'risk', START, START+timedelta(days=1), None)
      self.assertEqual(row[1:3], (START, date(2019,1,1)))
      quake, = await usgs.fetch(http, '', START, END, None)
      self.assertEqual(quake[1], START)
      detection, = await firms.fetch(http, '', START, END, 'mock')
      self.assertEqual(detection[2].hour, 1)
      self.assertEqual(detection[3:5], (29,-90))
      with self.assertRaisesRegex(SourceError,'FIRMS_MAP_KEY'):
        await firms.fetch(http, '', START, END, None)

  async def test_provider_errors_and_incomplete_axes(self):
    for module, payload in [(comtrade,dict(count=1,data=[],error='')),
                            (comtrade,dict(count=0,data=[],error='quota')),
                            (copernicus,dict(daily=dict(time=[],precipitation_sum=[])))]:
      async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200,json=payload))) as http:
        with self.assertRaises(SourceError): await module.fetch(http, 'era5', START, END, None)

  async def test_resume_after_outage(self):
    from dataclasses import replace
    calls = []
    async def fetch(http,dataset,lo,hi,key):
      calls.append(lo)
      return []
    src = replace(osint.SOURCES['gdelt'],fetch=fetch)
    with storage.connect(':memory:') as db:
      storage.init_observations(db, src.table, src.cols, src.keys)
      storage.commit_observations(db,src.table,src.cols,src.keys,[],('gdelt','risk',START))
      self.assertEqual(await osint.ingest(db,None,'gdelt',src,'risk',None,None,END,1),0)
      self.assertEqual(calls,[START,START+timedelta(days=1)])
