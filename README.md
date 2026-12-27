# Pricing simulation data

Python 3.11+ and a single DuckDB file. Install with
`python -m pip install -r requirements.txt`. Run offline tests with
`python -m unittest discover`. Use one writer per file.

## Ingestion

```sh
# Small public-data backfill. The end is exclusive.
python -m market_data --source coinmetrics defillama cftc pink_sheet \
  --start 2024-01-01 --end 2024-02-01 --db research.duckdb

# Requires FRED_API_KEY in the environment
python -m market_data --source alfred --db research.duckdb

# Incremental runs. First run can fetch decades of history.
python -m market_data --source coinmetrics defillama cftc pink_sheet --db research.duckdb
```

Omit --source for Coinbase only. --source all runs Coinbase, FRED, EIA,
PortWatch and the five sources below in sequence. Set FRED_API_KEY for
FRED and ALFRED and EIA_API_KEY for EIA. A source failure produces a
nonzero exit code and other sources continue. No paid endpoints are required.
Review provider terms before commercial use or redistribution.

| Source and reference | DuckDB relation | Datasets | Default start |
|---|---|---|---|
| [alfred](https://fred.stlouisfed.org/docs/api/fred/series_observations.html) | alfred.observation | CPIAUCSL, UNRATE, M2SL with inclusive real-time validity dates | 1990 |
| [coinmetrics](https://docs.coinmetrics.io/) | coinmetrics.asset_metric | btc, eth daily active addresses, transactions and market cap in USD | 2009 |
| [defillama](https://defillama.com/docs/api) | defillama.daily | ethereum_tvl, usd_stablecoins (USD value of USD-pegged supply), dex_volume (global daily USD) | 2014 |
| [cftc](https://publicreporting.cftc.gov/d/6dca-aqww) | cftc.position | legacy_futures across available contracts, commercial and noncommercial positions | 2006 |
| [pink_sheet](https://www.worldbank.org/en/research/commodity-markets) | pink_sheet.price | monthly nominal prices and workbook units, dated first of month | 1960 |

The original three OSINT sources default to 2019. Override an incremental
floor using MARKET_START_<SOURCE>_<DATASET> in uppercase with dots replaced
by underscores, e.g. `MARKET_START_COINMETRICS_ETH=2015-07-30`. Actual
coverage depends on the provider. Manual --start wins over floors and leaves
watermarks unchanged. Use it to extend existing history backward. OSINT
boundaries are UTC midnights and exclude today.

Incremental runs revisit --osint-overlap-days (default 90). Allow for release
lags when tuning this value. ALFRED and Pink Sheet refresh their configured
history each time to catch older revisions. DefiLlama supplies full charts
and Pink Sheet supplies a full workbook even for short windows. Workbook
missing markers and #VALUE! cells become SQL NULL. History records changed
rows, including explicit nulls. Missing rows do not delete past observations.

## Point-in-time research

Each OSINT relation has a _history table, a latest view and an _as_of
table macro installed when the source runs. Use explicit UTC offsets.

```sql
SELECT * FROM alfred.observation_as_of(TIMESTAMPTZ '2024-03-15 12:00:00+00')
WHERE series_id = 'UNRATE' ORDER BY observation_date DESC LIMIT 12;

SELECT * FROM cftc.position_as_of(now()) WHERE market ILIKE '%bitcoin%';
SELECT * FROM osint_health ORDER BY source, dataset;
```

ALFRED reconstructs the provider's vintage history. Its latest view contains
one row per series, observation and vintage start. The macro selects the
valid vintage as of the previous US Central calendar day, making each release
available at the following local midnight. This is a date-level convention.
The macro omits the future end of a vintage.

For all other OSINT sources, available_at is the local observed_at timestamp
of each version. A new backfill will therefore return no results for cutoffs
before ingestion. Exact published_at is unknown and remains NULL. In particular,
a COT report date is a position date and cannot establish publication time.
The Coinbase candle pipeline is unchanged.

osint_health shows the latest attempt, last successful run (including manual
runs), incremental next_start and the earliest and latest dates seen.
age_days measures the age of the observation period, which can be weeks for
monthly series. These bounds do not establish gap-free coverage. Inspect
osint_runs for partial windows, counts and revisions. Rerun the same command
after a failure to resume incremental ingestion or replay a manual interval.
