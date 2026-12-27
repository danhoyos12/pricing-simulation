"""Legacy Futures Only. Keep contract codes as strings, including leading zeroes."""
from datetime import date
from .provider import get_json, SourceError

URL = 'https://publicreporting.cftc.gov/resource/6dca-aqww.json'
DAY = 'report_date_as_yyyy_mm_dd'
CODE = 'cftc_contract_market_code'
FIELDS = ('open_interest_all', 'noncomm_positions_long_all', 'noncomm_positions_short_all',
          'noncomm_postions_spread_all', 'comm_positions_long_all', 'comm_positions_short_all')
COLUMNS = dict(contract_code='VARCHAR', report_date='DATE', market='VARCHAR',
               open_interest='BIGINT', noncommercial_long='BIGINT', noncommercial_short='BIGINT',
               noncommercial_spread='BIGINT', commercial_long='BIGINT', commercial_short='BIGINT')

async def fetch(http, dataset, start, end, key):
  params = {'$select': ','.join(('id', DAY, CODE, 'market_and_exchange_names', *FIELDS)),
            '$where': f"{DAY} >= '{start}T00:00:00' AND {DAY} < '{end}T00:00:00'",
            '$order': f'{DAY},{CODE},id', '$limit': 5000, '$offset': 0}
  rows, seen = [], set()
  while True:
    page = await get_json(http, URL, params, kind=list)
    for item in page:
      if item['id'] in seen: raise SourceError('Duplicate COT report')
      seen.add(item['id'])
      rows.append((item[CODE].strip(), date.fromisoformat(item[DAY][:10]),
                   item['market_and_exchange_names'], *(int(item[f]) for f in FIELDS)))
    if len(page) < params['$limit']: return rows
    params['$offset'] = len(rows)
