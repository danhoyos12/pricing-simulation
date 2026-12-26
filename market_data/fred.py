from datetime import date, timedelta
from .provider import get_json, number, check_page, SourceError

URL = 'https://api.stlouisfed.org/fred/series/observations'
SERIES = {
  'DFF': ('Federal funds effective rate', 'daily', 'percent'),
  'DGS2': ('2-year Treasury yield', 'daily', 'percent'),
  'DGS10': ('10-year Treasury yield', 'daily', 'percent'),
  'T10Y2Y': ('10-year minus 2-year Treasury yield', 'daily', 'percentage points'),
  'DTWEXBGS': ('Broad US dollar index', 'daily', 'index Jan 2006=100'),
  'M2SL': ('M2 money supply', 'monthly', 'USD billion'),
  'WALCL': ('Federal Reserve total assets', 'weekly', 'USD million'),
  'RRPONTSYD': ('Overnight reverse repo', 'daily', 'USD billion'),
  'CPIAUCSL': ('Consumer price index', 'monthly', 'index 1982-84=100'),
  'UNRATE': ('Unemployment rate', 'monthly', 'percent'),
  'VIXCLS': ('CBOE volatility index', 'daily', 'index'),
}

async def fetch(http, series, start, end, key):
  # The shared pipeline uses [start, end); FRED's API end is inclusive.
  params = dict(api_key=key, file_type='json', series_id=series, observation_start=str(start),
                observation_end=str(end-timedelta(days=1)), limit=10000, sort_order='asc', offset=0)
  rows, expected = [], None
  while True:
    data = await get_json(http, URL, params)
    page = data['observations']
    expected = check_page(int(data['count']), expected, len(page), params['offset'])
    rows.extend((series, date.fromisoformat(r['date']), *SERIES[series], number(r['value'])) for r in page)
    params['offset'] += len(page)
    if params['offset'] == expected: break
  if any(not start <= r[1] < end for r in rows): raise SourceError('FRED returned out-of-range dates')
  return rows
