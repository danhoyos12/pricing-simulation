"""Annual US trade with the world via UN Comtrade public preview."""
import asyncio
from datetime import date
from .provider import get_json, number, SourceError

URL = 'https://comtradeapi.un.org/public/v1/preview/C/A/HS'
COLUMNS = dict(reporter='INTEGER', period='DATE', partner='INTEGER', commodity='VARCHAR',
               flow='VARCHAR', classification='VARCHAR', value_usd='DOUBLE', net_kg='DOUBLE')

async def fetch(http, dataset, start, end, key):
  rows = []
  requested = False
  for year in range(start.year, end.year+1):
    day = date(year, 1, 1)
    if not start <= day < end: continue
    if requested: await asyncio.sleep(3)  # pace free preview requests
    requested = True
    params = dict(period=year, reporterCode=842, partnerCode=0, cmdCode='2709,2711,1001',
                  flowCode='M,X', partner2Code=0, customsCode='C00', motCode=0)
    data = await get_json(http, URL, params)
    if data['count'] != len(data['data']) or data['count'] > 6:
      raise SourceError('Unexpected trade result size')
    for r in data['data']:
      if r['cmdCode'] not in ('2709','2711','1001') or r['flowCode'] not in ('M','X'):
        raise SourceError('Unexpected trade commodity or flow')
      if (int(r['period']), r['reporterCode'], r['partnerCode']) != (year, 842, 0):
        raise SourceError('Unexpected trade dimensions')
      rows.append((842, day, 0, r['cmdCode'], r['flowCode'], r['classificationCode'],
                   number(r['primaryValue']), number(r['netWgt'])))
  return rows
