import unittest
from datetime import date, timedelta

from market_data import alfred, storage
from market_data.simulate import features, history, scenarios, simulate

CUTOFF = date(2020, 5, 1)


class SimulationTests(unittest.TestCase):
  def setUp(self):
    self.db = self.enterContext(storage.connect(':memory:'))
    self.db.execute("""INSERT INTO candles
        SELECT 'BTC-USD',86400, DATE '2020-01-01' + i::INT,1,300,100,100+i,10,now()
        FROM range(150) t(i)""")

  def test_cutoff_and_replay(self):
    result = simulate(self.db, 'BTC-USD', CUTOFF, backtest=4)
    self.assertEqual(result['close'], 220)
    self.assertAlmostEqual(result['features']['return_7d'], 220/213-1)
    self.assertEqual(result['loss_fraction'], 0)
    self.assertEqual(len(result['daily_prices']), 7)
    self.assertEqual(result['walk_forward']['windows'], 4)
    self.db.execute("UPDATE candles SET close=1 WHERE time >= '2020-05-01'")
    self.assertEqual(result, simulate(self.db, 'BTC-USD', CUTOFF, backtest=4))

  def test_complete_paths_only(self):
    frame = history(self.db, 'BTC-USD', CUTOFF)
    paths = scenarios(frame.close, features(frame), 7, 84)
    self.assertEqual(paths.index.max().date(), CUTOFF-timedelta(days=8))
    self.assertAlmostEqual(paths[7].min(), 220*220/213)
    with self.assertRaisesRegex(ValueError, '84 usable'):
      scenarios(frame.close, features(frame), 7, 85)

  def test_missing_day_and_stale_history(self):
    self.db.execute("DELETE FROM candles WHERE time='2020-04-19'")
    with self.assertRaisesRegex(ValueError, 'Missing features'):
      simulate(self.db, 'BTC-USD', CUTOFF)
    with self.assertRaisesRegex(ValueError, 'Last candle'):
      simulate(self.db, 'BTC-USD', date(2020, 4, 20))

  def test_alfred_release_and_revision(self):
    keys = ('series_id','observation_date','realtime_start')
    storage.init_observations(self.db, 'alfred.observation', alfred.COLUMNS, keys)
    storage.commit_observations(self.db, 'alfred.observation', alfred.COLUMNS, keys, [
        ('UNRATE',date(2019,12,1),date(2020,1,3),date(2020,4,9),3.5),
        ('UNRATE',date(2019,12,1),date(2020,4,10),date.max,4.1)])
    frame = history(self.db, 'BTC-USD', CUTOFF, True)
    self.assertEqual(frame.loc['2020-04-10','unemployment_pct'], 3.5)
    self.assertEqual(frame.loc['2020-04-11','unemployment_pct'], 4.1)
    self.assertEqual(simulate(self.db,'BTC-USD',CUTOFF,unemployment=True)['features']['unemployment_pct'],4.1)

  def test_limits(self):
    for args in [dict(neighbors=1),dict(horizon=0),dict(backtest=100)]:
      with self.assertRaises(ValueError): simulate(self.db, 'BTC-USD', CUTOFF, **args)
