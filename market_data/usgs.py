from datetime import datetime, UTC
from .provider import get_json, number, SourceError

URL = 'https://earthquake.usgs.gov/fdsnws/event/1/query'
COLUMNS = dict(event_id='VARCHAR', event_date='DATE', occurred_at='TIMESTAMPTZ',
               magnitude='DOUBLE', longitude='DOUBLE', latitude='DOUBLE', depth_km='DOUBLE',
               place='VARCHAR', tsunami_flag='BOOLEAN')

async def fetch(http, dataset, start, end, key):
  params = dict(format='geojson', starttime=str(start), endtime=str(end), minmagnitude=4.5,
                eventtype='earthquake', orderby='time-asc', limit=20000)
  data = await get_json(http, URL, params)
  if len(data['features']) >= 20000: raise SourceError('USGS result limit reached')
  rows = []
  for item in data['features']:
    p = item['properties']
    t = datetime.fromtimestamp(p['time']/1000, UTC)
    if t.date() == end and t.time() == datetime.min.time(): continue
    lon, lat, depth = item['geometry']['coordinates']
    rows.append((item['id'], t.date(), t, number(p['mag']), lon, lat, depth, p['place'], bool(p['tsunami'])))
  return rows
