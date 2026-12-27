from datetime import date, timedelta
from .provider import get_json, number, check_page

URL = 'https://api.eia.gov/v2/seriesid'
SERIES = {
  'PET.RWTC.D': ('WTI spot price', 'daily', 'USD/barrel'),
  'PET.RBRTE.D': ('Brent spot price', 'daily', 'USD/barrel'),
  'NG.RNGWHHD.D': ('Henry Hub spot price', 'daily', 'USD/MMBtu'),
  'PET.WCESTUS1.W': ('US crude stocks excluding SPR', 'weekly', 'thousand barrels'),
  'PET.WCSSTUS1.W': ('US Strategic Petroleum Reserve stocks', 'weekly', 'thousand barrels'),
  'PET.WGTSTUS1.W': ('US gasoline stocks', 'weekly', 'thousand barrels'),
  'PET.WDISTUS1.W': ('US distillate fuel oil stocks', 'weekly', 'thousand barrels'),
  'NG.NW2_EPG0_SWO_R48_BCF.W': ('Lower 48 working natural gas storage', 'weekly', 'billion cubic feet'),
}

async def fetch(http, series, start, end, key):
  params = {'api_key': key, 'start': str(start), 'end': str(end-timedelta(days=1)), 'data[0]': 'value',
            'sort[0][column]': 'period', 'sort[0][direction]': 'asc', 'length': 5000, 'offset': 0}
  rows, expected = [], None
  while True:
    data = (await get_json(http, f'{URL}/{series}', params))['response']
    page = data['data']
    expected = check_page(int(data['total']), expected, len(page), params['offset'])
    rows.extend((series, date.fromisoformat(r['period']), *SERIES[series], number(r['value'])) for r in page)
    params['offset'] += len(page)
    if params['offset'] == expected: break
  # The compatibility endpoint can return extra dates; enforce the requested window locally.
  return [r for r in rows if start <= r[1] < end]
