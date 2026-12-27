"""All real-time periods, including revisions to old observation dates."""
from datetime import date, timedelta
from .fred import URL
from .provider import get_json, check_page, number, SourceError

COLUMNS = dict(series_id='VARCHAR', observation_date='DATE', realtime_start='DATE',
               realtime_end='DATE', value='DOUBLE')

async def fetch(http, series, start, end, key):
  # All registered series are monthly. A 3660-day chunk can begin mid-month,
  # and the provider may include the observation for that entire month.
  lower = start
  if start.day != 1:
    lower = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
  if lower >= end: return []
  params = dict(series_id=series, api_key=key, file_type='json', output_type=1,
                observation_start=str(lower), observation_end=str(end-timedelta(days=1)),
                realtime_start='1776-07-04', realtime_end='9999-12-31',
                limit=10000, offset=0, sort_order='asc')
  rows, expected = [], None
  while True:
    data = await get_json(http, URL, params)
    page = data['observations']
    expected = check_page(int(data['count']), expected, len(page), params['offset'])
    for item in page:
      day = date.fromisoformat(item['date'])
      if not start <= day < end:
        # Only tolerate boundary overlap. Unrelated dates must fail the window.
        if day in (start.replace(day=1), end): continue
        raise SourceError(f'ALFRED returned {day} outside [{start}, {end})')
      first = date.fromisoformat(item['realtime_start'])
      last = date.fromisoformat(item['realtime_end'])
      if first > last: raise SourceError('Invalid vintage interval')
      rows.append((series, day, first, last, number(item['value'])))
    params['offset'] += len(page)
    if params['offset'] == expected:
      if expected and not rows: raise SourceError('ALFRED returned only out-of-window dates')
      return rows
