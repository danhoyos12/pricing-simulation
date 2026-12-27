"""FAS Production, Supply and Distribution bulk grain data."""
import csv
from datetime import date
from .bulk import lines
from .provider import get_response, number, SourceError

URL = 'https://apps.fas.usda.gov/psdonline/downloads/psd_grains_pulses_csv.zip'
COLUMNS = dict(commodity='VARCHAR', market_year='DATE', country='VARCHAR', attribute_id='VARCHAR',
               attribute_name='VARCHAR', unit='VARCHAR', amount='DOUBLE')

async def fetch(http, dataset, start, end, key):
  response = await get_response(http, URL, {})
  data = csv.DictReader(lines(response.content))
  rows = []
  seen = False
  for r in data:
    if r['Commodity_Code'] not in ('0410000', '0440000'): continue
    seen = True
    year = date(int(r['Market_Year']), 1, 1)
    if start <= year < end:
      rows.append((r['Commodity_Description'], year, r['Country_Code'], r['Attribute_ID'],
                   r['Attribute_Description'], r['Unit_Description'], number(r['Value'])))
  if not seen: raise SourceError('Missing USDA grain data')
  return rows
