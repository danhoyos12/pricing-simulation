from datetime import date, timedelta
from .provider import get_json, number, SourceError

URL = 'https://www.ncei.noaa.gov/access/services/data/v1'
COLUMNS = dict(station='VARCHAR', observation_date='DATE', max_c='DOUBLE', min_c='DOUBLE', rain_mm='DOUBLE')

async def fetch(http, station, start, end, key):
  params = dict(dataset='daily-summaries', stations=station, startDate=str(start),
                endDate=str(end-timedelta(days=1)), format='json', units='metric', dataTypes='TMAX,TMIN,PRCP')
  data = await get_json(http, URL, params, kind=list)
  rows = []
  for r in data:
    if r['STATION'] != station: raise SourceError('Unexpected NOAA station')
    rows.append((station, date.fromisoformat(r['DATE']), *(number(r.get(k)) for k in ('TMAX','TMIN','PRCP'))))
  return rows
