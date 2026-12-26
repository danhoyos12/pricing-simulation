# pricing-simulation

Lightweight market and economic intelligence ingestion into one DuckDB file. Python 3.11+; existing dependencies only (DuckDB, httpx, pandas).

## Run

From the repository root:

```powershell
python -m pip install -r requirements.txt
$env:DB_PATH = "C:\data\market_data.duckdb"
$env:FRED_API_KEY = "<your FRED key>"
$env:EIA_API_KEY = "<your EIA key>"
# Optional: set PROD_EXTRACT_PATH to the full log file path.
python -m market_data --source all
```

Register for a key at [FRED](https://fred.stlouisfed.org/docs/api/api_key.html) and [EIA](https://www.eia.gov/opendata/register.php). PortWatch does not require a key. Never commit API keys or a local database. The adapters use the [FRED observations API](https://fred.stlouisfed.org/docs/api/fred/series_observations.html) and [EIA v2 seriesid compatibility route](https://www.eia.gov/opendata/faqs.php).

```powershell
# Existing Coinbase-only workflows still work unchanged.
python -m market_data --quote USD --online-only

# Independently run any source(s) against the same DB_PATH or --db.
python -m market_data --source fred eia
python -m market_data --source portwatch
python -m market_data --source coinbase fred --products BTC-USD ETH-USD

# Small QA backfill into a separate file (end exclusive, UTC dates).
python -m market_data --source all --products BTC-USD --start 2024-01-01 --end 2024-02-01 --db qa.duckdb
```

`--source all` selects Coinbase, FRED, EIA and PortWatch. Without `--source`, only Coinbase runs, preserving existing jobs. `--db` overrides `DB_PATH`; `--log-file` overrides `PROD_EXTRACT_PATH`. Coinbase filters and candle controls apply only to Coinbase. OSINT dates must be midnight UTC. All windows use [start, end), excluding incomplete current UTC days/candles.

## Layout

```
market_data/
  __main__.py    # CLI + sequential source orchestration, shared DB connection
  coinbase.py    # Coinbase API and candle normalization
  pipeline.py    # Coinbase batching and watermark logic
  fred.py        # FRED series definitions and API adapter
  eia.py         # EIA energy series definitions and API adapter
  portwatch.py   # IMF PortWatch daily chokepoint adapter
  provider.py    # shared OSINT HTTP, retry and normalization helpers
  osint.py       # registry + date windows, source/dataset runs
  storage.py     # persistence, revision history and watermarks
  schema.sql     # base tables and run metadata
tests/
```

Add an independent OSINT adapter by implementing an async `fetch(http, dataset, start, end, key)` returning normalized rows; then register its table, column types, business keys and datasets in `osint.SOURCES`. Adapters do not open their own DB connection.

## Tables and views

| Object | Grain / purpose |
| --- | --- |
| `market_products` | Coinbase product |
| `candles` | Coinbase product, granularity, timestamp |
| `ingestion_state`, `ingestion_runs` | Existing Coinbase coverage and runs |
| `fred.observation`, `eia.observation` | Latest value per series and observation date |
| `fred.observation_history`, `eia.observation_history` | Changed versions of each observation |
| `portwatch.chokepoint_daily` | Latest aggregate activity per chokepoint and day |
| `portwatch.chokepoint_daily_history` | Changed versions of each daily observation |
| `osint_state` | Successfully covered date boundary per source and dataset |
| `osint_runs` | Per-dataset run status and row counts |

The existing Coinbase tables are unchanged. OSINT tables/views are created the first time that source runs. Source-specific metadata and the list of IDs live in the adapters. FRED and EIA store series_id, observation_date, name, frequency, unit, value and observed_at. PortWatch retains vessel-count and capacity fields from the [published layer](https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/Daily_Chokepoints_Data/FeatureServer/0).

Initial OSINT incremental history begins 2019-01-01. The default 90-day overlap (`--osint-overlap-days`) refreshes recent revisions and delayed reports. Successful windows commit data and coverage together. Failed windows do not advance coverage, and unrelated datasets/sources continue; the process exits nonzero if any source fails. Explicit backfills do not advance incremental coverage. Older revisions or reporting delays exceeding the overlap require a manual backfill. Missing observations stay null (not zero); a successful empty window advances coverage subject to overlap. Provider-side deletions are not modeled.

`observed_at` is the time this application stored a changed version, NOT the original release time. The initial historical pull contains current/revised values: use ALFRED vintages and release dates for point-in-time backtests. PortWatch capacity figures are estimates, not cargo manifests. Check provider licensing before redistributing data.

## QA

```powershell
python -m unittest discover -v
```

Tests use mocked HTTP responses and temporary DuckDB files; no real API credentials are needed.

After a small backfill, connect your SQL client to qa.duckdb:

```sql
SELECT source, dataset, status, windows, fetched_rows, new_versions
FROM osint_runs ORDER BY started_at DESC;

SELECT series_id, observation_date, value, unit
FROM fred.observation ORDER BY observation_date DESC LIMIT 20;

SELECT series_id, observation_date, value, unit
FROM eia.observation ORDER BY observation_date DESC LIMIT 20;

SELECT portid, portname, count(*) AS days, max(observation_date) AS latest
FROM portwatch.chokepoint_daily GROUP BY 1,2 ORDER BY 2;

SELECT product_id, count(*) AS candles FROM candles GROUP BY 1;
```

Run the same backfill twice to verify identical observations do not append history versions. Actual provider revisions legitimately create history records. For production incremental runs, omit `--start` and `--end`. Run only one process writing to the same DuckDB file at a time.
