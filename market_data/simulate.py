"""Replay historical daily price paths from comparable market conditions."""
import argparse
import json
import os
from datetime import UTC, date, datetime, timedelta

import duckdb
import pandas as pd


def history(db, product, cutoff, unemployment=False):
  # Candle timestamps mark the start of the day. Features become usable at close.
  db.execute("SET TimeZone = 'UTC'")
  extra = ''
  if unemployment:
    extra = """, (SELECT value FROM alfred.observation_as_of(c.time + INTERVAL '1 day')
                  WHERE series_id='UNRATE' AND observation_date <= c.time::DATE
                  ORDER BY observation_date DESC LIMIT 1) AS unemployment_pct"""
  frame = db.execute(f"""SELECT c.time::DATE AS day, close, volume {extra}
    FROM candles c WHERE product_id=? AND granularity=86400 AND c.time < ?::DATE
    ORDER BY c.time""", [product, cutoff]).df()
  if frame.empty:
    raise ValueError(f'No completed daily candles for {product}. Ingest with --granularity 86400.')
  if frame.day.iloc[-1].date() != cutoff - timedelta(days=1):
    raise ValueError(f'Last candle starts {frame.day.iloc[-1].date()}. Refresh data or select an earlier --as-of.')
  return frame.set_index('day').asfreq('D')


def features(frame):
  price = frame.close
  volume = frame.volume
  # Require 31 consecutive positive closes. Missing days cannot shorten a return.
  valid = (price.gt(0) & price.lt(float('inf'))).rolling(31).sum().eq(31)
  result = pd.DataFrame({
      'return_7d': price / price.shift(7) - 1,
      'daily_volatility_30d': price.pct_change(fill_method=None).rolling(30).std(),
      'volume_ratio_7d_30d': volume.rolling(7).mean() / volume.rolling(30).mean(),
  })
  if 'unemployment_pct' in frame:
    result['unemployment_pct'] = frame.unemployment_pct
  return result.where(valid).replace([float('inf'), -float('inf')], float('nan'))


def scenarios(price, inputs, horizon, neighbors):
  current = inputs.iloc[-1]
  if current.isna().any():
    raise ValueError('Missing features. Check 31 consecutive daily candles, volume and requested vintages.')
  # Every candidate must have a complete outcome by the forecast origin.
  complete = price.gt(0) & price.lt(float('inf'))
  known = complete.rolling(horizon).sum().shift(-horizon).eq(horizon)
  train = inputs.loc[known].dropna()
  if len(train) < neighbors:
    raise ValueError(f'Only {len(train)} usable historical paths for {neighbors} neighbors. Ingest more history.')
  scale = train.std(ddof=0).replace(0, 1)
  distance = ((train - current) / scale).pow(2).sum(axis=1)
  origins = distance.nsmallest(neighbors).index
  paths = pd.DataFrame({i: price.loc[origins + pd.Timedelta(days=i)].to_numpy()
                        for i in range(1, horizon+1)}, index=origins)
  return paths.div(price.loc[origins], axis=0) * price.iloc[-1]


def simulate(db, product, cutoff, horizon=7, neighbors=30, backtest=0, unemployment=False):
  if not 1 <= horizon <= 90 or neighbors < 2 or backtest < 0:
    raise ValueError('Use a horizon of 1–90 days, at least two neighbors and nonnegative backtest count.')
  if cutoff > datetime.now(UTC).date(): raise ValueError('Future cutoff')
  frame = history(db, product, cutoff, unemployment)
  x = features(frame)
  price = frame.close
  paths = scenarios(price, x, horizon, neighbors)
  bands = paths.quantile([.1,.5,.9]).T
  bands.columns = ['p10','p50','p90']
  result = dict(product=product, as_of=cutoff.isoformat(), close=float(price.iloc[-1]),
                horizon_days=horizon, neighbors=neighbors, features=x.iloc[-1].to_dict(),
                loss_fraction=float((paths[horizon] < price.iloc[-1]).mean()),
                daily_prices=[dict(day=i, **row.to_dict()) for i,row in bands.iterrows()])
  if backtest:
    if backtest*horizon + 30 + neighbors + horizon > len(price):
      raise ValueError('Insufficient candles for requested backtest. Reduce --backtest or ingest more history.')
    errors, baseline, hits = [], [], []
    for stop in range(len(price)-backtest*horizon, len(price), horizon):
      # Refit scaling and select paths on this prefix only.
      end_prices = scenarios(price.iloc[:stop], x.iloc[:stop], horizon, neighbors)[horizon]
      actual = price.iloc[stop+horizon-1]
      if not 0 < actual < float('inf'): raise ValueError('Missing or invalid backtest outcome')
      errors.append(abs(end_prices.median()/actual - 1))
      baseline.append(abs(price.iloc[stop-1]/actual - 1))
      low, high = end_prices.quantile([.1,.9])
      hits.append(low <= actual <= high)
    result['walk_forward'] = dict(windows=backtest, median_mape_pct=100*sum(errors)/backtest,
                                  unchanged_mape_pct=100*sum(baseline)/backtest,
                                  p10_p90_coverage=float(sum(hits)/backtest))
  return result


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument('--db', default=os.getenv('DB_PATH', 'market_data.duckdb'))
  parser.add_argument('--product', type=str.upper, default='BTC-USD')
  parser.add_argument('--as-of', type=date.fromisoformat, default=datetime.now(UTC).date(),
                      help='Forecast origin at UTC midnight, YYYY-MM-DD')
  parser.add_argument('--horizon', type=int, default=7)
  parser.add_argument('--neighbors', type=int, default=30)
  parser.add_argument('--backtest', type=int, default=0, help='Number of non-overlapping walk-forward windows')
  parser.add_argument('--unemployment', action='store_true', help='Include ALFRED UNRATE vintages')
  args = parser.parse_args()
  try:
    with duckdb.connect(args.db, read_only=True) as db:
      result = simulate(db, args.product, args.as_of, args.horizon, args.neighbors,
                        args.backtest, args.unemployment)
    print(json.dumps(result, indent=2, allow_nan=False))
  except (ValueError, duckdb.Error) as exc:
    parser.error(str(exc))


if __name__ == '__main__':
  main()
