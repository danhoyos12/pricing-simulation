from datetime import datetime
from io import BytesIO
import re
from .provider import get_response, number, SourceError

INDEX = 'https://www.worldbank.org/en/research/commodity-markets'
LINK = r'https://thedocs\.worldbank\.org/en/doc/[\w-]+/related/CMO-Historical-Data-Monthly\.xlsx'
COLUMNS = dict(commodity='VARCHAR', observation_date='DATE', unit='VARCHAR', value='DOUBLE')

def parse(content, start, end):
  from openpyxl import load_workbook
  book = load_workbook(BytesIO(content), read_only=True, data_only=True)
  try:
    rows = iter(book['Monthly Prices'].values)
    names = next(row for row in rows if 'Crude oil, Brent' in row)
    units = next(rows)
    columns = [(i, name.strip(), units[i].strip()) for i, name in enumerate(names) if i and name]
    result = []
    months = 0
    for row in rows:
      if not row[0]: continue
      day = datetime.strptime(row[0], '%YM%m').date()
      months += 1
      if start <= day < end:
        for i, name, unit in columns:
          value = None if row[i] in ('…', '...', '#VALUE!') else number(row[i])
          result.append((name, day, unit, value))
    if not months: raise SourceError('Empty Pink Sheet')
    return result
  finally:
    book.close()

async def fetch(http, dataset, start, end, key):
  index = await get_response(http, INDEX, {})
  link = re.search(LINK, index.text)
  if not link: raise SourceError('Monthly workbook link missing')
  response = await get_response(http, link.group(), {})
  return parse(response.content, start, end)
