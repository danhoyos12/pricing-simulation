from datetime import date
from .provider import get_json, check_page, SourceError

URL = ('https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/'
       'Daily_Chokepoints_Data/FeatureServer/0/query')
VESSELS = ('n_container', 'n_dry_bulk', 'n_general_cargo', 'n_roro', 'n_tanker', 'n_cargo', 'n_total')
CAPACITY = ('capacity_container', 'capacity_dry_bulk', 'capacity_general_cargo',
            'capacity_roro', 'capacity_tanker', 'capacity_cargo', 'capacity')
COLUMNS = dict(portid='VARCHAR', observation_date='DATE', portname='VARCHAR',
               **{k: 'BIGINT' for k in VESSELS + CAPACITY})

async def fetch(http, dataset, start, end, key=None):
  where = f"date >= DATE '{start}' AND date < DATE '{end}'"
  params = dict(where=where, f='json', returnCountOnly='true')
  count = int((await get_json(http, URL, params))['count'])
  if count < 0: raise SourceError('Invalid PortWatch count')
  params = dict(where=where, f='json', returnGeometry='false', orderByFields='ObjectId ASC',
                outFields=','.join(('ObjectId', 'year', 'month', 'day', 'portid', 'portname')+VESSELS+CAPACITY),
                resultRecordCount=5000, resultOffset=0)
  rows, object_ids = [], set()
  while len(rows) < count:
    page = (await get_json(http, URL, params))['features']
    check_page(count, count, len(page), len(rows))
    for item in page:
      r = item['attributes']
      if r['ObjectId'] in object_ids: raise SourceError('Duplicate PortWatch ObjectId')
      object_ids.add(r['ObjectId'])
      day, metrics = date(r['year'], r['month'], r['day']), tuple(r[k] for k in VESSELS+CAPACITY)
      if not start <= day < end: raise SourceError('PortWatch returned out-of-range dates')
      if any(v is not None and type(v) is not int for v in metrics):
        raise SourceError('Invalid PortWatch integer metric')
      rows.append((r['portid'], day, r['portname'], *metrics))
    params['resultOffset'] += len(page)
  # A changing upstream layer is an incomplete window, not a successful watermark.
  actual = int((await get_json(http, URL, dict(where=where, f='json', returnCountOnly='true')))['count'])
  if actual != count: raise SourceError('PortWatch row count changed during extraction')
  return rows
