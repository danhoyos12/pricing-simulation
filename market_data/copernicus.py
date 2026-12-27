"""Selected ECMWF ERA5 and ERA5-Land reanalysis via Open-Meteo."""
from datetime import date, timedelta
from .provider import get_json, number, SourceError

URL = 'https://archive-api.open-meteo.com/v1/archive'
COLUMNS = dict(model='VARCHAR', observation_date='DATE', latitude='DOUBLE', longitude='DOUBLE',
               temperature_c='DOUBLE', precipitation_mm='DOUBLE')

async def fetch(http, model, start, end, key):
  fields = 'temperature_2m_mean' + (',precipitation_sum' if model == 'era5' else '')
  params = dict(latitude=41.6, longitude=-93.6, start_date=str(start), end_date=str(end-timedelta(days=1)),
                daily=fields, models=model, timezone='GMT')
  data = await get_json(http, URL, params)
  daily = data['daily']
  dates = daily['time']
  rain = daily['precipitation_sum'] if model == 'era5' else [None]*len(dates)
  if len(dates) != (end-start).days: raise SourceError('Incomplete ERA5 date axis')
  return [(model, date.fromisoformat(day), data['latitude'], data['longitude'], number(temp), number(mm))
          for day, temp, mm in zip(dates, daily['temperature_2m_mean'], rain, strict=True)]
