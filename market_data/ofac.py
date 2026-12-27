"""Current SDN list. Record changes only when a complete snapshot is available."""
import csv
from io import StringIO
from .provider import get_response, SourceError

URL = 'https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN.CSV'
COLUMNS = dict(entity_id='BIGINT', snapshot_date='DATE', entity_name='VARCHAR',
               entity_type='VARCHAR', programs='VARCHAR', remarks='VARCHAR', active='BOOLEAN')

async def fetch(http, dataset, start, end, key):
  response = await get_response(http, URL, {})
  rows = []
  for row in csv.reader(StringIO(response.content.decode('utf-8-sig').rstrip('\x1a\r\n')), strict=True):
    if len(row) != 12 or not row[1]: raise SourceError('Unexpected SDN layout')
    clean = [None if v.strip() == '-0-' else v.strip() for v in row]
    rows.append((int(row[0]), start, clean[1], clean[2], clean[3], clean[11], True))
  if not rows: raise SourceError('Empty SDN list')
  return rows

def reconcile(db, rows, today):
  current = {r[0] for r in rows}
  previous = db.execute('SELECT * EXCLUDE(observed_at) FROM ofac.entity WHERE active').fetchall()
  removed = [r for r in previous if r[0] not in current]
  if len(removed) > max(1, len(previous) // 10):
    raise SourceError('Unusually large SDN removal count, verify snapshot')
  # Keep the original detection date on unchanged records for idempotent replays.
  prior = {r[0]: r for r in previous}
  changes = [r for r in rows if r[0] not in prior or prior[r[0]][2:] != r[2:]]
  return changes + [(r[0], today, *r[2:-1], False) for r in removed]

def init_changes(db):
  db.execute("""CREATE OR REPLACE VIEW ofac.change_event AS
    WITH changes AS (
      SELECT *, lag(active) OVER (PARTITION BY entity_id ORDER BY observed_at) AS prior_active
      FROM ofac.entity_history
    )
    SELECT * EXCLUDE(prior_active),
      CASE WHEN NOT active THEN 'removed'
           WHEN prior_active IS NULL THEN 'first_seen'
           WHEN NOT prior_active THEN 'relisted'
           ELSE 'modified' END AS change_type
    FROM changes""")
  db.execute(r"""CREATE OR REPLACE VIEW ofac.digital_currency_address AS
    WITH matches AS (
      SELECT entity_id, entity_name, observed_at,
        unnest(regexp_extract_all(remarks,
          'Digital Currency Address - ([A-Za-z0-9]+) ([^;\s]+)', ['asset','address'])) AS entry
      FROM ofac.entity WHERE active
    )
    SELECT entity_id, entity_name, observed_at, entry.asset AS asset,
           rtrim(entry.address, '.') AS address FROM matches""")
