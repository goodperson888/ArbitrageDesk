"""Cross-machine restoration and fresh reconciliation against offline venue fixtures."""
import base64
import copy
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

from src.web import config_transfer as transfer
from src.execution import position_transfer
from src.execution.console import ExecutionConsole
from src.execution.journal import OrderJournal, execution_lease
from src.execution.history import TradeHistory
from src.execution.reconcile_pair import reconcile_pair
from src.execution.position_recovery import resume_proof_valid
import test_position_recovery as recovery

PASSWORD = 'offline-position-transfer-password'


class PositionTransferTests(unittest.TestCase):
    setUp = recovery.PositionRecoveryTests.setUp
    write_state = recovery.PositionRecoveryTests.write_state

    def destination(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def bundle(self):
        return transfer.collect(self.root, {}, include_positions=True)

    def round_trip(self, bundle):
        raw = transfer.seal(bundle, PASSWORD)
        self.assertNotIn(b'original-execution', raw)
        return transfer.open_backup(base64.b64encode(raw).decode(), PASSWORD)[0]

    def test_new_backup_is_timezone_explicit_and_legacy_backup_remains_importable(self):
        bundle = self.bundle()
        self.assertEqual(bundle['schema'], 3)
        self.assertEqual(bundle['trading']['time_basis'], 'utc')
        self.assertIn('时区', transfer.summary(bundle)['time_note'])
        broken = copy.deepcopy(bundle)
        state = broken['trading']['states']['data/hedge_state_lighter_arcus.json']
        state['positions'][0]['open_time'] = '2026-07-01T10:00:00'
        with self.assertRaisesRegex(transfer.TransferError, '时区'):
            transfer.seal(broken, PASSWORD)
        legacy = copy.deepcopy(bundle)
        legacy['schema'] = 2
        legacy['trading'] = position_transfer.restored_times(legacy['trading'])
        legacy['trading'].pop('time_basis')
        restored = self.round_trip(legacy)
        self.assertEqual(restored['schema'], 2)
        self.assertIn('原电脑重新导出', transfer.summary(restored)['time_note'])

    def test_restore_preserves_original_targets_and_reconciles_against_live_quantities(self):
        self.state['positions'][0]['entry_target'] = {'channel': {'center_bps': 11, 'lower_bps': 4,
            'upper_bps': 23}, 'target_bps': 11}
        self.state.update(resume_verified=True, resume_proof={'checked_at': 'old-machine-proof'})
        self.path.write_text(json.dumps(self.state, default=lambda value: value.isoformat()))
        bundle = self.round_trip(self.bundle())
        state = bundle['trading']['states']['data/hedge_state_lighter_arcus.json']
        self.assertNotIn('resume_proof', state)
        self.assertFalse(state['resume_verified'])
        dest = self.destination()
        transfer.restore(dest, bundle)
        imported = json.loads((dest/'data/hedge_state_lighter_arcus.json').read_text())
        self.assertEqual(imported['positions'][0]['entry_target'], self.state['positions'][0]['entry_target'])
        self.assertEqual(imported['positions'][0]['id'], 'original')
        report = reconcile_pair(dest, ['lighter', 'arcus'])
        self.assertTrue(report['resume_ready'])
        self.assertIs(report['orders_submitted'], False)
        checked = json.loads((dest/'data/hedge_state_lighter_arcus.json').read_text())
        self.assertTrue(resume_proof_valid(checked, ['lighter', 'arcus']))
        self.path = dest/'data/hedge_state_lighter_arcus.json'
        strategy, _, _ = recovery.PositionRecoveryTests.strategy(self)
        self.assertTrue(strategy.resume_verified_position())
        self.assertEqual(strategy.positions[0].entry_target, self.state['positions'][0]['entry_target'])
        self.assertEqual(strategy.positions[0].status, 'open')
        self.assertTrue((dest/'data/STOP_EXECUTION').exists(), 'read-only verification does not enable orders')
        self.arcus.place_order.assert_not_called()
        self.lighter.place_order.assert_not_called()

    def test_already_flat_platforms_mark_imported_position_closed(self):
        dest = self.destination()
        transfer.restore(dest, self.bundle())
        self.account['positions'].clear()
        self.arcus_positions.clear()
        self.assertTrue(reconcile_pair(dest, ['lighter', 'arcus'])['accounts_flat'])
        saved = json.loads((dest/'data/hedge_state_lighter_arcus.json').read_text())
        self.assertEqual(saved['positions'][0]['status'], 'closed')

    def test_mismatch_and_changed_account_never_create_resume_proof(self):
        dest = self.destination()
        transfer.restore(dest, self.bundle())
        self.account['positions'][0]['position'] = '1'
        with self.assertRaises(ValueError):
            reconcile_pair(dest, ['lighter', 'arcus'])
        saved = json.loads((dest/'data/hedge_state_lighter_arcus.json').read_text())
        self.assertFalse(saved['resume_verified'])
        with (dest/'.env').open('a') as handle:
            handle.write('LIGHTER_ACCOUNT_INDEX=99\n')
        self.lighter.client.get.reset_mock()
        with self.assertRaisesRegex(ValueError, '原账户不一致'):
            reconcile_pair(dest, ['lighter', 'arcus'])
        self.lighter.client.get.assert_not_called()

    def test_closed_and_recovered_history_merges_without_platform_queries(self):
        self.state['positions'][0].update(status='closed', accounting_pending=True,
                                         pending_funding_venues=['arcus'], rollback_category='price_moved')
        self.path.write_text(json.dumps(self.state, default=lambda value: value.isoformat()))
        dest = self.destination()
        (dest/'data').mkdir()
        local = copy.deepcopy(self.state)
        local['positions'][0].update(id='existing-closed', accounting_pending=False, pending_funding_venues=[])
        path = dest/'data/hedge_state_lighter_arcus.json'
        path.write_text(json.dumps(local, default=lambda value: value.isoformat()))
        transfer.restore(dest, self.round_trip(self.bundle()))
        rows = json.loads(path.read_text())['positions']
        self.assertEqual({row['id'] for row in rows}, {'existing-closed', 'original'})
        self.assertTrue(rows[0]['accounting_pending'])
        self.assertEqual(rows[0]['rollback_category'], 'price_moved')
        self.assertEqual(json.loads((dest/'data/console_execution.json').read_text())['venues'], [])
        self.arcus.account.assert_not_called()
        self.lighter.client.get.assert_not_called()

    def test_unknown_intents_are_durable_and_never_replayed(self):
        source = OrderJournal(self.root/'data/execution_orders.sqlite')
        intent = {'symbol': 'PUMP', 'side': 'sell', 'size': 3065}
        source.reserve('lighter', '7', 'original-v', intent)
        dest = self.destination()
        bundle = self.round_trip(self.bundle())
        transfer.restore(dest, bundle)
        journal = OrderJournal(dest/'data/execution_orders.sqlite')
        row, fresh = journal.reserve('lighter', '7', 'original-v', intent)
        self.assertFalse(fresh)
        self.assertEqual(row['state'], 'submitting')
        with self.assertRaisesRegex(RuntimeError, '未核对订单'):
            journal.reserve('lighter', '7', 'new-entry', intent)
        transfer.restore(dest, bundle)  # Same durable identities merge idempotently.
        self.assertEqual(len(journal.summary()), 1)

    def test_linked_receipts_and_cached_platform_fills_restore_without_querying(self):
        history = TradeHistory(self.root/'data/hedge_events.sqlite')
        history.append('order_receipt', position_id='original', venue='lighter', order_id='order-7',
                       filled_size=3065, average_price=.003913, fees_usdc=0)
        history.append('order_receipt', position_id='unrelated', venue='lighter', order_id='skip-me')
        history.append('stage_started', position_id='original', stage='skip-observation')
        cached = {'rows': [{'venue': 'lighter', 'order_id': 'order-7', 'fees_usdc': 0}],
                  'orders_submitted': False}
        (self.root/'data/platform-order-history.json').write_text(json.dumps(cached))
        bundle = self.round_trip(self.bundle())
        self.assertEqual(len(bundle['trading']['events']), 1)
        dest = self.destination()
        transfer.restore(dest, bundle)
        transfer.restore(dest, bundle)
        restored = TradeHistory(dest/'data/hedge_events.sqlite').recent()
        self.assertEqual(len(restored), 1, 'repeated imports must not duplicate fill receipts')
        self.assertEqual(restored[0]['detail']['order_id'], 'order-7')
        self.assertEqual(json.loads((dest/'data/platform-order-history.json').read_text()), cached)
        self.arcus.account.assert_not_called()
        self.lighter.client.get.assert_not_called()

    def test_event_export_uses_indexed_identity_lookups_and_keeps_each_receipt_once(self):
        history = TradeHistory(self.root/'data/hedge_events.sqlite')
        history.append('order_receipt', position_id='original', execution_id='original-execution',
                       venue='lighter', order_id='both-linked')
        history.append('order_receipt', execution_id='original-execution', venue='arcus', order_id='exec-only')
        history.append('order_receipt', position_id='other', venue='lighter', order_id='skip-other')
        history.append('blocked', position_id='original', reason='skip-observation')
        bundle = self.bundle()
        self.assertEqual([row['detail']['order_id'] for row in bundle['trading']['events']],
                         ['both-linked', 'exec-only'])
        with closing(sqlite3.connect(history.path)) as db, db:
            db.execute('CREATE TEMP TABLE transfer_ids(id PRIMARY KEY)')
            db.execute("INSERT INTO transfer_ids VALUES('original')")
            sql = position_transfer._event_export_sql(db, '?')
            plan = [row[3] for row in db.execute('EXPLAIN QUERY PLAN ' + sql, ('blocked',))]
        for index in ('idx_events_position_id', 'idx_events_execution_id'):
            self.assertTrue(any('SEARCH' in step and index in step for step in plan), plan)

    def test_event_export_reads_old_stores_without_creating_indexes(self):
        history = TradeHistory(self.root/'data/hedge_events.sqlite')
        history.append('order_receipt', position_id='original', order_id='old-receipt')
        with closing(sqlite3.connect(history.path)) as db, db:
            db.execute('DROP INDEX idx_events_position_id')
            db.execute('DROP INDEX idx_events_execution_id')
        rows = self.bundle()['trading']['events']
        self.assertEqual([row['detail']['order_id'] for row in rows], ['old-receipt'])
        with closing(sqlite3.connect(history.path)) as db:
            names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertNotIn('idx_events_position_id', names)
        self.assertNotIn('idx_events_execution_id', names)

    def test_invalid_paths_duplicate_ids_and_multiple_live_scopes_are_rejected(self):
        bundle = self.bundle()
        for mutate in (
            lambda p: p['trading']['states'].update({'../../escape': {}}),
            lambda p: p['trading']['states']['data/hedge_state_lighter_arcus.json']['positions'].append(
                copy.deepcopy(p['trading']['states']['data/hedge_state_lighter_arcus.json']['positions'][0])),
            lambda p: p['trading']['states'].update({'data/hedge_state_arcus_lighter.json':
                copy.deepcopy(p['trading']['states']['data/hedge_state_lighter_arcus.json'])}),
            lambda p: p['trading']['states']['data/hedge_state_lighter_arcus.json']['positions'][0].pop('open_time')):
            bad = copy.deepcopy(bundle); mutate(bad)
            with self.assertRaises(transfer.TransferError):
                transfer.seal(bad, PASSWORD)

    def test_restore_failure_keeps_stop_and_durable_journal_without_partial_state(self):
        source = OrderJournal(self.root/'data/execution_orders.sqlite')
        source.reserve('lighter', '7', 'original-v', {'symbol': 'PUMP'})
        bundle, dest = self.bundle(), self.destination()
        writer = transfer._write_private
        def fail_state(path, content):
            if path.name.startswith('hedge_state'):
                raise OSError('offline simulated write failure')
            writer(path, content)
        with patch.object(transfer, '_write_private', side_effect=fail_state), self.assertRaises(transfer.TransferError):
            transfer.restore(dest, bundle)
        self.assertTrue((dest/'data/STOP_EXECUTION').exists())
        self.assertFalse((dest/'data/hedge_state_lighter_arcus.json').exists())
        self.assertFalse((dest/'.env').exists())
        journal = OrderJournal(dest/'data/execution_orders.sqlite')
        self.assertEqual(journal.find('lighter', '7', 'original-v')['state'], 'submitting')

    def test_reconciliation_starts_only_after_restart_and_uses_original_scope(self):
        dest = self.destination()
        transfer.restore(dest, self.bundle())
        console = ExecutionConsole(dest, Mock())
        console.migration_pending_restart = True
        with patch.object(console, '_auto_reconcile_loop') as check:
            console.status()
            check.assert_not_called()
            console.migration_pending_restart = False
            console.status()
            console._reconcile_thread.join(timeout=2)
            args = check.call_args.args
            self.assertEqual(args[0], ['lighter', 'arcus'])
            self.assertEqual(args[2], ['lighter', 'arcus'])

    def test_portfolio_multiple_groups_preserve_same_anchor_and_managed_venues(self):
        extra = copy.deepcopy(self.state['positions'][0]); extra.update(id='second', lighter_venue='lighter_rh')
        self.state['positions'].append(extra)
        self.state['runtime_scope'] = {'version': 1, 'managed_venues': ['lighter', 'arcus', 'lighter_rh'],
                                      'entry_venues': ['arcus', 'lighter_rh']}
        self.path.write_text(json.dumps(self.state, default=lambda value: value.isoformat()))
        with (self.root/'.env').open('a') as handle:
            handle.write('LIGHTER_RH_ACCOUNT_INDEX=9\n')
        bundle = self.round_trip(self.bundle())
        dest = self.destination(); transfer.restore(dest, bundle)
        console = json.loads((dest/'data/console_execution.json').read_text())
        self.assertEqual(console['venues'], ['lighter', 'arcus'])
        state = json.loads((dest/'data/hedge_state_lighter_arcus.json').read_text())
        self.assertEqual(len(state['positions']), 2)
        self.assertEqual(state['runtime_scope'], self.state['runtime_scope'])
        self.assertEqual(set(state['migration_accounts']), {'lighter', 'arcus', 'lighter_rh'})
