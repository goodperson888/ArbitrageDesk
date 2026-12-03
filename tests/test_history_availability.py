import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.api_v2.history import MultiVenueHistory
from src.web.history_availability import DAY, history_availability


class HistoryAvailabilityTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'history.sqlite'
        self.store = MultiVenueHistory(self.path)
        self.now = 20_000_000 // 3600 * 3600

    def add(self, days, symbol='GME-PERP', buy='arcus', sell='lighter', value=2):
        with self.store._connect() as db:
            db.execute('INSERT INTO observations VALUES(?,?,?,?,?,?,?,?,?,?)',
                       (symbol, self.now-days*DAY, buy+'->'+sell, buy, sell, value, 0, 0, 1, None))

    def test_history_releases_connection_on_success_and_failure_without_waiting_for_gc(self):
        self.add(1)
        with self.store._connect() as connection:
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM observations').fetchone()[0], 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            connection.execute('SELECT 1')
        with self.assertRaisesRegex(RuntimeError, 'fixture'):
            with self.store._connect() as failed:
                failed.execute('DELETE FROM observations')
                raise RuntimeError('fixture')
        with self.assertRaises(sqlite3.ProgrammingError):
            failed.execute('SELECT 1')
        with self.store._connect() as connection:
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM observations').fetchone()[0], 1)

    def read(self, **kwargs):
        with patch('src.web.history_availability.time.time', return_value=self.now):
            return history_availability(self.path, 'GME-PERP', **kwargs)

    def test_extent_survives_rollup_and_excludes_other_symbols_routes_and_expired_history(self):
        for age in (100, 50, 20, 3, 0):
            self.add(age)
        self.add(89, buy='lighter_rh')
        self.add(88, symbol='SUI-PERP')
        self.add(-1)
        with self.store._connect() as db:
            for _ in range(12):
                self.store._archive_history(db, self.now)
        result = self.read(pair='arcus->lighter')
        self.assertEqual(result['first_timestamp'], self.now-50*DAY)
        self.assertEqual(result['last_timestamp'], self.now)
        self.assertEqual(self.read(venues=('arcus','lighter'))['first_timestamp'], self.now-50*DAY)
        self.assertEqual(self.read()['first_timestamp'], self.now-89*DAY)
        self.assertIsNone(self.read(pair='lighter->arcus')['first_timestamp'])

    def test_missing_storage_is_not_created_and_does_not_invent_history(self):
        path = self.path.parent/'missing.sqlite'
        result = history_availability(path, 'GME-PERP')
        self.assertIsNone(result['first_timestamp'])
        self.assertIsNone(result['last_timestamp'])
        self.assertFalse(path.exists())

    def test_reads_are_cached_bounded_and_do_not_write_to_database(self):
        self.add(1)
        before = self.path.read_bytes()
        first = self.read()
        with patch('src.web.history_availability.sqlite3.connect', side_effect=AssertionError('duplicate read')):
            self.assertEqual(self.read(), first)
        self.assertEqual(before, self.path.read_bytes())
        with patch('src.web.history_availability.time.time', return_value=self.now+61):
            self.assertEqual(history_availability(self.path,'GME-PERP')['first_timestamp'],self.now-DAY)

    def test_web_endpoint_canonicalizes_symbol_without_initializing_traders(self):
        from src.web import app as web
        self.add(1)
        with patch.object(web, 'ROOT', self.path.parent), \
                patch('src.web.history_availability.history_availability', return_value={'first_timestamp':123}) as read, \
                patch.object(web, 'ensure_initialized', side_effect=AssertionError('trading initialization')):
            response = web.app.test_client().get('/api/history-availability?symbol=GME&pair=arcus-%3Elighter')
            self.assertEqual(response.status_code,200)
            self.assertEqual(read.call_args.args[1:3],('GME-PERP','arcus->lighter'))
            self.assertEqual(web.app.test_client().get('/api/history-availability').status_code,400)
        with patch('src.web.history_availability.history_availability',side_effect=sqlite3.OperationalError('busy')):
            response=web.app.test_client().get('/api/history-availability?symbol=GME')
            self.assertEqual(response.status_code,503)
            self.assertNotIn('first_timestamp',response.get_json())
