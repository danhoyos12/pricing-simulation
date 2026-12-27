"""All real-time periods, including revisions to old observation dates."""
from datetime import date, timedelta
from .fred import URL
from .provider import get_json, check_page, number, SourceError

COLUMNS = dict(series_id='VARCHAR', observation_date='DATE', realtime_start='DATE',
               realtime_end='DATE', value='DOUBLE')

async def fetch(http, series, start, end, key):
  params = dict(series_id=series, api_key=key, file_type='json', output_type=1,
                observation_start=str(start), observation_end=str(end-timedelta(days=1)),
                realtime_start='1776-07-04', realtime_end='9999-12-31',
                limit=10000, offset=0, sort_order='asc')
  rows, expected = [], None
  while True:
    data = await get_json(http, URL, params)
    page = data['observations']
    expected = check_page(int(data['count']), expected, len(page), len(rows))
    for item in page:
      first = date.fromisoformat(item['realtime_start'])
      last = date.fromisoformat(item['realtime_end'])
      if first > last: raise SourceError('Invalid vintage interval')
      rows.append((series, date.fromisoformat(item['date']), first, last, number(item['value'])))
    if len(rows) == expected: return rows
    params['offset'] = len(rows)
