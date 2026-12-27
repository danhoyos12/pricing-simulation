from datetime import datetime, UTC
from .provider import get_json, number, SourceError

URLS = {
  'ethereum_tvl': 'https://api.llama.fi/v2/historicalChainTvl/Ethereum',
  'usd_stablecoins': 'https://stablecoins.llama.fi/stablecoincharts/all',
  'dex_volume': 'https://api.llama.fi/overview/dexs',
}
COLUMNS = dict(metric='VARCHAR', observation_date='DATE', value_usd='DOUBLE')

async def fetch(http, metric, start, end, key):
  url = URLS[metric]
  if metric == 'dex_volume':
    data = await get_json(http, url, {'excludeTotalDataChartBreakdown': 'true'})
    points = data['totalDataChart']
  else:
    data = await get_json(http, url, {}, kind=list)
    points = [(p['date'], p['tvl'] if metric == 'ethereum_tvl'
               else p['totalCirculatingUSD']['peggedUSD']) for p in data]
  if not points: raise SourceError('Empty historical chart')
  rows = []
  for stamp, value in points:
    day = datetime.fromtimestamp(int(stamp), UTC).date()
    if start <= day < end: rows.append((metric, day, number(value)))
  return rows
