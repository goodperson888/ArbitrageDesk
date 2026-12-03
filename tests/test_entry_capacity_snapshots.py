"""A vacant group warms accounts; a full group limit makes no entry REST reads."""
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import test_account_snapshots as fixtures
from src.execution.account_snapshot import AccountSnapshotCache, entry_snapshot_ready
from src.execution.worker import ExecutionWorker


class EntryCapacitySnapshotTests(unittest.TestCase):
    def strategy(self, count=3, limit=4, single=False):
        return SimpleNamespace(positions=[SimpleNamespace(status='open') for _ in range(count)],
            max_positions=limit, halted_reason=None, runtime_single_position_cycle=single,
            position_monitor=None, position_size=12, grid_enabled=False)

    def test_partial_full_lowered_limit_and_closed_groups_follow_actual_capacity(self):
        strategy = self.strategy()
        self.assertTrue(entry_snapshot_ready(strategy))
        strategy.max_positions = 3
        self.assertFalse(entry_snapshot_ready(strategy))
        strategy.max_positions = 2
        self.assertFalse(entry_snapshot_ready(strategy))
        strategy.positions[0].status = strategy.positions[1].status = 'closed'
        self.assertTrue(entry_snapshot_ready(strategy))
        strategy.positions[2].status = 'reconcile_required'
        self.assertFalse(entry_snapshot_ready(strategy))

    def test_single_cycle_grid_and_halt_do_not_change_trading_authority(self):
        strategy = self.strategy(single=True)
        self.assertFalse(entry_snapshot_ready(strategy))
        strategy.grid_enabled = True
        self.assertTrue(entry_snapshot_ready(strategy))
        strategy.halted_reason = 'unknown order'
        self.assertFalse(entry_snapshot_ready(strategy))
        strategy.halted_reason = None
        strategy.entry_capacity_reason = lambda: '已达每日尝试次数上限'
        self.assertFalse(entry_snapshot_ready(strategy))

    def test_background_loop_makes_no_reads_while_full_and_resumes_after_slot_is_released(self):
        strategy = self.strategy(count=4)
        read = Mock(return_value={})
        cache = AccountSnapshotCache(read, lambda: 'fixture')
        cache.background_ready = lambda: entry_snapshot_ready(strategy)
        cache.wake = Mock()
        def wait(_):
            if cache.wake.wait.call_count == 1:
                read.assert_not_called()
                self.assertFalse(cache.status()['background_refresh_enabled'])
                strategy.positions[0].status = 'closed'
            else:
                cache.stop_event.set()
        cache.wake.wait.side_effect = wait
        cache._run()
        read.assert_called_once_with()

    def test_hot_limit_increase_and_close_wake_maintenance_only_on_capacity_transition(self):
        with tempfile.TemporaryDirectory() as tmp:
            strategy = self.strategy(count=1, limit=1, single=True)
            worker = ExecutionWorker(strategy, ['BTC'], live=True, kill_path=Path(tmp)/'STOP')
            cache = AccountSnapshotCache(lambda: {}, lambda: 'fixture')
            worker._entry_account_caches = [cache]
            cache.wake = Mock()
            worker._sync_entry_snapshot_maintenance()
            self.assertFalse(worker._entry_accounts_were_ready)
            cache.wake.set.reset_mock()
            def reload():
                strategy.max_positions = 2
                return True
            strategy.reload_runtime_config = reload
            worker._reload_entry_configuration()
            self.assertFalse(worker.single_position_cycle)
            self.assertTrue(worker._entry_accounts_were_ready)
            cache.wake.set.assert_called_once_with()
            cache.wake.set.reset_mock()
            worker._sync_entry_snapshot_maintenance()
            cache.wake.set.assert_not_called()
            strategy.positions.append(SimpleNamespace(status='open'))
            worker._sync_entry_snapshot_maintenance()
            self.assertFalse(worker._entry_accounts_were_ready)
            cache.wake.set.reset_mock()
            strategy.positions[0].status = 'closed'
            worker._sync_entry_snapshot_maintenance()
            self.assertTrue(worker._entry_accounts_were_ready)
            cache.wake.set.assert_called_once_with()

    def test_notification_bursts_invalidate_without_increasing_periodic_request_rate(self):
        clock = [100.0]
        read = Mock(return_value={})
        cache = AccountSnapshotCache(read, lambda: 'fixture')
        cache.wake = Mock()
        def wait(_):
            clock[0] += 1
            cache.invalidate()
            if cache.wake.wait.call_count >= 6:
                cache.stop_event.set()
        cache.wake.wait.side_effect = wait
        with patch('src.execution.account_snapshot.time.monotonic', side_effect=lambda: clock[0]):
            cache._run()
        self.assertEqual(read.call_count, 2)

    def test_stop_close_only_and_target_completion_suspend_entry_refresh(self):
        with tempfile.TemporaryDirectory() as tmp:
            worker = ExecutionWorker(self.strategy(), ['BTC'], live=True,
                single_position_cycle=False, kill_path=Path(tmp)/'STOP')
            self.assertTrue(worker._entry_accounts_ready())
            worker.close_only = True
            self.assertFalse(worker._entry_accounts_ready())
            worker.close_only = False
            worker.target_notional = worker.target_filled_notional = 100
            self.assertFalse(worker._entry_accounts_ready())
            worker.target_notional = 0
            worker.kill_path.touch()
            self.assertFalse(worker._entry_accounts_ready())
            worker.kill_path.unlink()
            worker.stop()
            self.assertFalse(worker._entry_accounts_ready())


class InitialFullPortfolioTests(unittest.TestCase):
    setUp = fixtures.AccountAdapterTests.setUp
    lighter = fixtures.AccountAdapterTests.lighter

    def test_full_portfolio_predicate_is_installed_before_any_background_read_starts(self):
        adapter = self.lighter()
        strategy = SimpleNamespace(variational_trader=adapter, lighter_trader=None,
            positions=[SimpleNamespace(status='open')], max_positions=1, halted_reason=None)
        worker = ExecutionWorker(strategy, ['BTC'], live=True, kill_path=Path(self.tmp.name)/'STOP')
        def start(cache):
            self.assertFalse(cache.background_ready())
        with patch.object(adapter, 'start_account_watch'), patch.object(AccountSnapshotCache, 'start', start):
            with worker._discovery_session():
                self.assertFalse(adapter._account_snapshot_cache.status()['background_refresh_enabled'])
                adapter.public.client.get.assert_not_called()
                adapter.bridge.call.assert_not_called()
