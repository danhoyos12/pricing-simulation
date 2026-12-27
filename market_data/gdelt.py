"""GDELT 1 daily exports, partitioned by discovery day rather than event day."""
import csv
from datetime import datetime
from .bulk import lines
from .provider import get_response, SourceError

COLUMNS = dict(event_id='BIGINT', discovery_date='DATE', event_date='DATE', event_code='VARCHAR',
               root_code='VARCHAR', actor1='VARCHAR', actor2='VARCHAR', country='VARCHAR',
               latitude='DOUBLE', longitude='DOUBLE', mentions='BIGINT', tone='DOUBLE', url='VARCHAR')

async def fetch(http, dataset, start, end, key):
  url = f'https://data.gdeltproject.org/events/{start:%Y%m%d}.export.CSV.zip'
  response = await get_response(http, url, {})
  rows = []
  for row in csv.reader(lines(response.content), delimiter='\t', quoting=csv.QUOTE_NONE):
    if len(row) != 58 or row[56] != start.strftime('%Y%m%d'):
      raise SourceError('Unexpected GDELT export date or layout')
    if row[28] in ('14', '18', '19', '20') or row[26] == '163':
      rows.append((int(row[0]), start, datetime.strptime(row[1], '%Y%m%d').date(),
                   row[26], row[28], row[6], row[16], row[51], row[53] or None,
                   row[54] or None, int(row[31]), float(row[34]), row[57]))
  if not rows: raise SourceError('No matching events in daily GDELT archive')
  return rows

def init_summary(db):
  db.execute("""CREATE OR REPLACE VIEW gdelt.daily_risk AS
    SELECT discovery_date, country, root_code, count(*) AS events,
           sum(mentions) AS mentions, avg(tone) AS mean_tone
    FROM gdelt.event GROUP BY discovery_date, country, root_code""")
