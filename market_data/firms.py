"""NOAA-20 VIIRS thermal anomalies. FIRMS MAP_KEY is optional for the recent feed."""
import csv
from datetime import datetime, UTC, timedelta
from io import StringIO
from .provider import get_response, number, SourceError

URL = 'https://firms.modaps.eosdis.nasa.gov/data/active_fire/viirs-noaa-20/csv/J1_VIIRS_C2_USA_contiguous_and_Hawaii_7d.csv'
COLUMNS = dict(satellite='VARCHAR', acquisition_date='DATE', acquired_at='TIMESTAMPTZ',
               latitude='DOUBLE', longitude='DOUBLE', confidence='VARCHAR', frp_mw='DOUBLE')

async def fetch(http, dataset, start, end, key):
  url = URL
  if key:
    url = f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/VIIRS_NOAA20_NRT/-100,25,-80,32/{(end-start).days}/{start}'
  elif start < datetime.now(UTC).date()-timedelta(days=6):
    raise SourceError('Set FIRMS_MAP_KEY for older dates or use the last six complete days')
  response = await get_response(http, url, {})
  reader = csv.DictReader(StringIO(response.content.decode('utf-8-sig')))
  if not {'latitude','longitude','acq_date','acq_time','satellite','confidence','frp'} <= set(reader.fieldnames or []):
    raise SourceError('Invalid FIRMS CSV, check key and quota')
  rows = []
  for r in reader:
    lat, lon = float(r['latitude']), float(r['longitude'])
    if not (25 <= lat <= 32 and -100 <= lon <= -80): continue
    t = datetime.strptime(r['acq_date']+r['acq_time'].zfill(4), '%Y-%m-%d%H%M').replace(tzinfo=UTC)
    if start <= t.date() < end:
      rows.append((r['satellite'], t.date(), t, lat, lon, r['confidence'], number(r['frp'])))
  return rows
