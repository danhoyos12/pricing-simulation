# Pricing simulation data

Python 3.11+ and a single DuckDB file. Install with
`python -m pip install -r requirements.txt`. Run offline tests with
`python -m unittest discover`. Use one writer per file.

## Events, trade and environmental data

Run the eight additional feeds in the same environment and database as the other sources.

```sh
python -m market_data --source gdelt ofac comtrade usda usgs noaa firms copernicus
```

They also run under `--source all`. The default remains Coinbase alone. The eight new
feeds require no additional credentials for their default initial windows. Existing
FRED, ALFRED and EIA credentials still apply to `all`. Check licensing before
deployment, especially the non-commercial Open-Meteo public endpoint.

| Feed and table | Initial scope | Subsequent runs |
|---|---|---|
| [GDELT 1 daily exports](https://data.gdeltproject.org/events/index.html) · gdelt.event | Three complete UTC discovery days of protests, assaults, fighting, mass violence and sanctions (roots 14, 18–20 or event 163) | Replay one day. Run after the previous day's archive appears. |
| [OFAC](https://ofac.treasury.gov/sanctions-list-service) · ofac.entity | Current Specially Designated Nationals list | Compare current IDs and tracked fields to the last snapshot. Filter on active for current listings. |
| [UN Comtrade](https://comtradeapi.un.org/) · comtrade.trade_flow | US imports and exports with the world for HS 2709, 2711 and 1001 (crude oil, petroleum gases and wheat) | Recheck annual data since 2020. Public preview calls are paced. |
| [USDA FAS PSD](https://apps.fas.usda.gov/psdonline/) · usda.grain | Wheat and corn by country, market year and attribute, with original units | Refresh the bulk history from 2000 to capture revisions. |
| [USGS](https://earthquake.usgs.gov/fdsnws/event/1/) · usgs.earthquake | One year of global earthquakes of magnitude 4.5 and above | Replay seven days in windows of at most 90 days. |
| [NOAA NCEI](https://www.ncei.noaa.gov/access/services/) · noaa.daily | One year of daily highs, lows (°C) and precipitation (mm) at Houston Intercontinental and Des Moines | Replay 90 days to capture reporting lags. |
| [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) · firms.detection | Six complete days of NOAA-20 VIIRS detections within 25–32° N, 100–80° W, filtered from the contiguous US and Hawaii feed | Replay two days. Anomalies alone cannot establish facility damage. |
| [Copernicus via Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api) · copernicus.daily | ECMWF ERA5 and ERA5-Land at the grid points returned near Des Moines (41.6, −93.6). Daily UTC mean temperature for both, precipitation for ERA5 only. | One year ending ten days behind today, replay 90 days. ERA5-Land precipitation is intentionally NULL. |

Copernicus data is accessed through the [Open-Meteo](https://open-meteo.com/)
historical API. Contains modified Copernicus Climate Change Service information.
Review [Open-Meteo terms](https://open-meteo.com/en/terms) before commercial use.
The public endpoint in this adapter is for non-commercial research.

### History and recovery

- Manual intervals are UTC dates with an exclusive end. For example,
  `python -m market_data --source usgs noaa --start 2024-01-01 --end 2024-02-01`.
  Annual series use January 1 as a period label. GDELT partitions by discovery
  date because articles can discuss earlier events. Large backfills download
  one archive per day. A missing archive fails the window and can be retried.
- Use `MARKET_START_COMTRADE_US_WORLD=2019-01-01` or the equivalent uppercase
  MARKET_START_SOURCE_DATASET setting to change the initial date. Use
  `--osint-overlap-days` to override incremental replay lengths. Manual
  backfills preserve watermarks. Older missed intervals remain pending.
- Set FIRMS_MAP_KEY for older intervals and after outages exceeding six days.
  The keyed path requests VIIRS_NOAA20_NRT for the full bounding box, subject
  to NASA availability and quotas. Keep the key out of logs and source control.
- OFAC skips manual backfills. The first snapshot establishes a baseline.
  ofac.change_event labels first_seen, modified, removed and relisted based
  on local observations. The removal guard rejects unusually large drops
  (more than 10%, with a one-record allowance). Verify changes against OFAC.
  ofac.digital_currency_address extracts matching remarks from active records
  only. It is incomplete and unsuitable for compliance screening.
- Each new table has a _history table and an _as_of(timestamp) macro.
  Availability starts at ingestion. Backfilled snapshots cannot prove when
  the data was originally published. osint_health.last_date for OFAC tracks
  the latest change. Check last_success for polling freshness.

```sql
SELECT * FROM osint_health ORDER BY source, dataset;
SELECT * FROM gdelt.daily_risk ORDER BY discovery_date DESC, mentions DESC LIMIT 20;
SELECT * FROM ofac.change_event WHERE change_type = 'removed' ORDER BY observed_at DESC;
SELECT * FROM usgs.earthquake_as_of(now()) ORDER BY occurred_at DESC LIMIT 10;
```
