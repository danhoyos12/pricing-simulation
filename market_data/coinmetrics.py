from datetime import date
from .provider import get_json, number, SourceError

URL = 'https://community-api.coinmetrics.io/v4/timeseries/asset-metrics'
METRICS = {'AdrActCnt': 'addresses', 'TxCnt': 'transactions', 'CapMrktCurUSD': 'USD'}
COLUMNS = dict(asset='VARCHAR', observation_date='DATE', metric='VARCHAR', unit='VARCHAR', value='DOUBLE')

async def fetch(http, asset, start, end, key):
  params = dict(assets=asset, metrics=','.join(METRICS), frequency='1d', page_size=1000,
                start_time=str(start), end_time=str(end), end_inclusive='false')
  rows, seen = [], set()
  while True:
    page = await get_json(http, URL, params)
    for item in page['data']:
      if item['asset'] != asset: raise SourceError('Unexpected asset')
      day = date.fromisoformat(item['time'][:10])
      for metric, unit in METRICS.items():
        rows.append((asset, day, metric, unit, number(item[metric])))
    token = page.get('next_page_token')
    if not token: return rows
    if token in seen or not page['data']: raise SourceError('Invalid Coin Metrics pagination')
    seen.add(token)
    params['next_page_token'] = token
