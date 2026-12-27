# Pricing simulation data

Lightweight market and economic intelligence ingestion. 
Python 3.11+ and a single DuckDB file. 
- Install with: `python -m pip install -r requirements.txt`.
- Run offline tests with:`python -m unittest discover`.
- Use one writer per file.


## Phase 5 — Daily price scenarios

Run from the repository root. Use the same `--db` path or DB_PATH for ingestion
and simulation. Skip the first command if you already have enough daily candles.

```sh
python -m market_data --products BTC-USD --granularity 86400 --start 2023-01-01
python -m market_data.simulate --product BTC-USD --horizon 7 --backtest 12
python -m market_data.simulate --product BTC-USD --as-of 2025-01-01 --horizon 30 > scenarios.json
```

The CLI opens DuckDB read-only and prints JSON. It makes no network requests.
The forecast starts at UTC midnight on the selected date (today by default).
The prior day's candle must be present. Use daily candles with positive closes
and a nonzero 30-day volume average. For a horizon of H days, K neighbors and
B backtest windows, plan for at least 30 + K + H × (1 + B) consecutive candles.
A manual backfill can extend an existing database's history.

- Features are trailing seven-day return, sample standard deviation of 30 daily
  returns and the ratio of seven-day to 30-day average volume. Returns are fractions.
  Add `--unemployment` after ingesting ALFRED to include the latest US unemployment
  rate available at each close via the existing vintage macro.
- Each forecast uses only historical starts whose entire outcome is known.
  It scales features by training standard deviations, selects the nearest
  `--neighbors` starts (default 30) by Euclidean distance and rebases each
  subsequent close path to the current price. Missing candle days break paths.
- Daily p10, p50 and p90 are empirical price percentiles. Day 1 ends at the
  next UTC midnight. loss_fraction measures the share ending below the starting
  price at the requested horizon (1–90 days). Paths may overlap, so these
  summaries are exploratory and have no guaranteed coverage.
- `--backtest B` repeats the calculation over the last B non-overlapping horizons.
  Compare median_mape_pct with unchanged_mape_pct (lower mean absolute percentage
  error wins). p10_p90_coverage is the fraction of terminal outcomes inside the band.
  Historical Coinbase candles reflect the current stored version. Corrections
  to those candles cannot be reconstructed. Other feeds without historical
  publication times are excluded from this initial model.
