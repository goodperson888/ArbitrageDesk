"""Housekeeping preserves durable trading evidence and skips busy databases."""
import gzip
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from unittest.mock import patch

from src.common.maintenance import Maintenance, archive_diagnostics, rotate_log


class MaintenanceTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def database(self, rows):
        path = self.root / 'data/hedge_events.sqlite'
        path.parent.mkdir()
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE events(id INTEGER PRIMARY KEY, timestamp TEXT, event TEXT, detail TEXT)')
            db.executemany('INSERT INTO events VALUES(?,?,?,?)', rows)
        return path

    def test_log_rotates_with_existing_append_handle_and_keeps_bounded_tail(self):
        path = self.root / 'execution-runtime.log'
        path.write_bytes(b'old line\n' * 30 + b'newest line\n')
        with path.open('ab') as writer:
            self.assertTrue(rotate_log(path, limit=64, backups=2))
            writer.write(b'after rotation\n')
            writer.flush()
        self.assertEqual(path.read_bytes(), b'after rotation\n')
        tail = path.with_suffix('.log.1').read_bytes()
        self.assertLessEqual(len(tail), 64)
        self.assertTrue(tail.endswith(b'newest line\n'))
        for _ in range(3):
            path.write_bytes(b'next\n' * 30)
            rotate_log(path, limit=64, backups=2)
        self.assertTrue(path.with_suffix('.log.2').is_file())
        self.assertFalse(path.with_suffix('.log.3').exists())

    def test_failed_log_archive_does_not_truncate_live_log(self):
        path = self.root / 'web.log'
        original = b'keep\n' * 30
        path.write_bytes(original)
        with patch('src.common.maintenance.os.replace', side_effect=OSError('fixture')):
            with self.assertRaises(OSError):
                rotate_log(path, limit=64)
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(list(self.root.glob('.rotating-*')), [])

    def test_symbolic_log_is_never_followed(self):
        source = self.root / 'source'
        source.write_bytes(b'keep' * 30)
        path = self.root / 'web.log'
        try:
            path.symlink_to(source)
        except OSError:
            self.skipTest('Host does not permit symbolic links')
        self.assertFalse(rotate_log(path, limit=64))
        self.assertEqual(source.stat().st_size, 120)

    def test_only_old_unlinked_observations_are_archived(self):
        old, recent = '2026-10-01T10:00:00+00:00', '2026-12-02T10:00:00+00:00'
        rows = [(1, old, 'quote_evaluation', '{"symbol":"BTC"}'),
                (2, old, 'stage_completed', '{"position_id":"open-position"}'),
                (3, old, 'blocked', '{"execution_id":"closed-execution"}'),
                (4, old, 'order_filled', '{}'), (5, recent, 'blocked', '{}'),
                (6, old, 'blocked', 'invalid'), (7, old, 'blocked', '[]')]
        path = self.database(rows)
        cursor, count, complete = archive_diagnostics(self.root, now=datetime(2026, 12, 3, tzinfo=timezone.utc))
        self.assertEqual((cursor, count, complete), (7, 1, True))
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual([row[0] for row in db.execute('SELECT id FROM events')], [2, 3, 4, 5, 6, 7])
        archive, = (self.root / 'logs/diagnostic-archive').glob('*.gz')
        with gzip.open(archive, 'rt', encoding='utf-8') as stream:
            archived = [json.loads(row) for row in stream]
        self.assertEqual(archived, [dict(id=1, timestamp=old, event='quote_evaluation', detail={'symbol': 'BTC'})])

    def test_archive_failure_and_database_lock_preserve_records(self):
        path = self.database([(1, '2020-01-01', 'blocked', '{}')])
        with patch('src.common.maintenance.gzip.GzipFile', side_effect=OSError('fixture')):
            with self.assertRaises(OSError):
                archive_diagnostics(self.root)
        self.assertEqual(list((self.root / 'logs/diagnostic-archive').glob('*.gz')), [])
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM events').fetchone()[0], 1)
            db.execute('BEGIN EXCLUSIVE')
            with self.assertRaises(sqlite3.OperationalError):
                archive_diagnostics(self.root)

    def test_history_scan_advances_in_bounded_pages_and_does_not_create_missing_store(self):
        self.assertEqual(archive_diagnostics(self.root), (0, 0, True))
        self.assertFalse((self.root / 'data').exists())
        self.database([(n, '2020-01-01', 'order_filled', '{}') for n in range(1, 8)])
        self.assertEqual(archive_diagnostics(self.root, batch=3), (3, 0, False))
        self.assertEqual(archive_diagnostics(self.root, cursor=6, batch=3), (7, 0, True))

    def test_background_tick_only_rotates_allowlisted_logs(self):
        directory = self.root / 'logs'
        directory.mkdir()
        normal, evidence = directory / 'web.log', directory / 'order-receipts.log'
        normal.write_bytes(b'x' * 100)
        evidence.write_bytes(b'y' * 100)
        with patch('src.common.maintenance.rotate_log', wraps=lambda p: rotate_log(p, limit=64)):
            Maintenance(self.root).tick()
        self.assertEqual(normal.stat().st_size, 0)
        self.assertEqual(evidence.stat().st_size, 100)


if __name__ == '__main__':
    unittest.main()
