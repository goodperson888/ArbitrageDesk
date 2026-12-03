import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from src.web.diagnostics import Diagnostics


class DiagnosticStorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Diagnostics(Path(self.tmp.name) / 'diagnostics.sqlite')

    def test_backup_recovery_and_signed_venue_events_are_recorded(self):
        codes = ('CONFIG_BACKUP_EXPORTED', 'CONFIG_BACKUP_IMPORTED',
                 'NETWORK_PROXY_UPDATED', 'EXECUTION_MONITOR_STARTED',
                 'EXECUTION_WAIT_ONCE_STARTED', 'EXECUTION_ROUTE_FALLBACK',
                 'EXECUTION_ENTRIES_RESUMED', 'EXECUTION_PAIR_RESUME_READY',
                 'EXECUTION_PAIR_AUTO_RECONCILED', 'LIGHTER_RH_VERIFIED',
                 'ARCUS_VERIFIED', 'STANDX_VERIFIED', 'EXECUTION_PAIR_RECONCILED',
                 'EXECUTION_PAIR_RECONCILE_BLOCKED', 'PLATFORM_HISTORY_READ')
        for code in codes:
            self.store.record(code)
        self.assertEqual({row['code'] for row in self.store.recent()}, set(codes))

    def test_disk_failure_keeps_sanitized_events_without_breaking_control(self):
        with patch.object(self.store, '_connect', side_effect=PermissionError('private-disk-secret')):
            try:
                raise ValueError('private-request-secret')
            except ValueError as exc:
                self.store.record('UNHANDLED_ERROR', '/api/operations', 500, exc=exc)
            self.store.record('EXECUTION_STOP_REQUESTED')
            rows = self.store.recent()
        self.assertEqual({row['code'] for row in rows},
                         {'UNHANDLED_ERROR', 'EXECUTION_STOP_REQUESTED', 'DIAGNOSTICS_STORAGE_FAILED'})
        self.assertIn('test_diagnostics.py', next(row['location'] for row in rows
                                                if row['code'] == 'UNHANDLED_ERROR'))
        self.assertNotIn('private-', json.dumps(rows))
        restored = self.store.recent()
        self.assertEqual({row['event_id'] for row in rows}, {row['event_id'] for row in restored})
        self.assertEqual(len(Diagnostics(self.store.path).recent()), 3)
        self.assertEqual(len(self.store.pending), 0)
        self.assertIsNone(self.store.storage_failure)

    def test_failed_read_exposes_safe_storage_status_and_recovers(self):
        self.store.record('SERVICE_STARTED')
        with patch.object(self.store, '_connect', side_effect=sqlite3.DatabaseError('private-error')):
            rows = self.store.recent()
        self.assertEqual(rows[0]['code'], 'DIAGNOSTICS_STORAGE_FAILED')
        self.assertNotIn('private-error', json.dumps(rows))
        self.assertEqual({row['code'] for row in self.store.recent()},
                         {'SERVICE_STARTED', 'DIAGNOSTICS_STORAGE_FAILED'})

    def test_failure_buffer_and_result_limits_are_bounded(self):
        with patch.object(self.store, '_connect', side_effect=OSError('disk full')):
            for number in range(250):
                self.store.record('HTTP_REJECTED', '/api/test/' + str(number), 500)
            self.assertEqual(len(self.store.pending), 200)
            self.assertEqual(len(self.store.recent(1000)), 200)
            self.assertEqual(self.store.recent(0), [])
        rows = self.store.recent(200)
        self.assertEqual(len(rows), 200)
        self.assertIn('DIAGNOSTICS_STORAGE_FAILED', {row['code'] for row in rows})

    def test_database_lock_does_not_hold_a_control_request_for_seconds(self):
        self.store.record('SERVICE_STARTED')
        db = sqlite3.connect(self.store.path)
        self.addCleanup(db.close)
        db.execute('BEGIN EXCLUSIVE')
        try:
            started = time.monotonic()
            self.store.record('EXECUTION_STOP_REQUESTED')
            self.assertLess(time.monotonic() - started, .75)
            self.assertEqual(len(self.store.pending), 1)
        finally:
            db.rollback()
        rows = self.store.recent()
        self.assertEqual({row['code'] for row in rows},
                         {'SERVICE_STARTED', 'EXECUTION_STOP_REQUESTED', 'DIAGNOSTICS_STORAGE_FAILED'})

    def test_failed_transaction_does_not_duplicate_buffered_records(self):
        with patch.object(self.store, '_connect', side_effect=OSError('disk full')):
            self.store.record('CONFIG_BACKUP_IMPORTED')
        original = self.store._flush

        def fail_after_insert(db, rows=()):
            original(db, rows)
            raise sqlite3.OperationalError('private-write-failure')

        with patch.object(self.store, '_flush', side_effect=fail_after_insert):
            self.store.record('EXECUTION_STOP_REQUESTED')
        rows = self.store.recent()
        self.assertEqual(len(rows), 3)
        self.assertEqual(len({row['event_id'] for row in rows}), 3)
        self.assertEqual(len(self.store.recent()), 3)
