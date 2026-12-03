"""Offline barriers keep completed hedge work ahead of advisory callbacks."""
from concurrent.futures import Future
from itertools import count
from types import SimpleNamespace
import threading
import unittest
from unittest.mock import Mock, patch

import test_multi_position_execution as fixtures
from src.execution.entry_scheduler import EntryWait, current_entry, entry_groups
from src.execution.entry_wait import order_wait_ready, order_wait_scope


class ResumePriorityTests(unittest.TestCase):
    def test_completed_receipt_and_quote_drain_before_monitor_or_candidate_callback(self):
        ready, blocked = Future(), Future()
        ready.set_result(None)
        events = []
        s = SimpleNamespace(halted_reason=None, positions=[], max_positions=3,
                            _route_trader_pairs=[], variational_trader=object(), lighter_trader=object())
        def steps(opportunity, **kwargs):
            task = current_entry()
            task.phase, task.submitted = 'first', True
            events.append('sent')
            yield EntryWait((ready,))
            task.phase = 'hedge'
            events.append('receipt')
            yield EntryWait((ready,))
            events.append('quote')
            yield EntryWait((blocked,))
            events.append('finished')
            return True
        def more():
            events.append('candidate')
        def observe():
            events.append('monitor')
            blocked.set_result(None)
        s._entry_steps_scoped = steps
        op = SimpleNamespace(symbol='BTC')
        with patch('src.execution.entry_scheduler.time.monotonic', side_effect=count(0, .1)):
            result = entry_groups(s, [dict(opportunity=op)], observe=observe, more_prepared=more)
        self.assertEqual(events, ['candidate', 'sent', 'receipt', 'quote', 'monitor', 'finished'])
        self.assertTrue(result[0][1])
        self.assertFalse(order_wait_ready(), 'readiness leaked outside the coordinator callback')

    def test_nested_order_wait_readiness_restores_after_exception(self):
        with order_wait_scope(lambda: True):
            self.assertTrue(order_wait_ready())
            with self.assertRaises(RuntimeError):
                with order_wait_scope(lambda: False):
                    self.assertFalse(order_wait_ready())
                    raise RuntimeError('fixture')
            self.assertTrue(order_wait_ready())
        self.assertFalse(order_wait_ready())


class WorkerResumeTests(unittest.TestCase):
    setUp = fixtures.MultiPositionTests.setUp
    worker = fixtures.MultiPositionTests.worker
    opportunity = fixtures.MultiPositionTests.opportunity
    enter = fixtures.MultiPositionTests.enter

    def test_completed_transport_interrupts_monitor_before_position_checks_and_publish(self):
        self.enter('BTC')
        worker, ready = self.worker(), threading.Event()
        monitor = SimpleNamespace(poll=Mock(side_effect=lambda *a, **k: ready.set()), publish_tick=Mock())
        self.s.position_monitor = monitor
        with order_wait_scope(ready.is_set), patch.object(self.s, 'close_reason') as check:
            worker._monitor_during_entry_wait('ETH')
        monitor.poll.assert_called_once()
        check.assert_not_called()
        monitor.publish_tick.assert_not_called()

    def test_ready_transport_skips_monitor_without_moving_writes_off_coordinator(self):
        worker = self.worker()
        self.s.position_monitor = SimpleNamespace(poll=Mock(), publish_tick=Mock())
        with order_wait_scope(lambda: True):
            worker._monitor_during_entry_wait('ETH')
        self.s.position_monitor.poll.assert_not_called()
        self.s.position_monitor.publish_tick.assert_not_called()

    def test_unwind_accounts_start_before_final_failure_is_persisted_and_are_not_read_twice(self):
        started, persisted = threading.Event(), threading.Event()
        reads, proof_sends = [], []
        original_send, append = self.a.place_order, self.s.history.append
        owner = threading.get_ident()
        def first(*args, **kwargs):
            receipt = original_send(*args, **kwargs)
            self.b.price = 110  # After the known first fill, the hedge fails.
            return receipt
        def prepare(trader, symbol, side, size):
            self.assertNotEqual(threading.get_ident(), owner)
            reads.append(trader.venue)
            started.set()
            self.assertTrue(persisted.wait(2), 'preparation blocked decision persistence')
            return trader.position_snapshot(symbol), (trader, symbol, side, size)
        def log(event, **fields):
            if event == 'hedge_decision' and fields.get('decision') == 'unwind':
                self.assertTrue(started.wait(2), 'read started after the final failure event')
                append(event, **fields)
                persisted.set()
                return
            return append(event, **fields)
        def close(trader, symbol, side, size, *, proof, quote, **kwargs):
            self.assertEqual(proof, (trader, symbol, side, size))
            saved = self.s.state_path.read_text()
            self.assertIn('"submitting"', saved)
            proof_sends.append(trader.venue)
            return trader.close_position(symbol, side, size, **kwargs)
        try:
            with patch.object(self.a, 'place_order', side_effect=first), \
                    patch.object(type(self.a), 'prepare_close_retry', prepare, create=True), \
                    patch.object(type(self.a), 'close_position_from_proof', close, create=True), \
                    patch.object(self.s.history, 'append', side_effect=log):
                self.assertFalse(self.s.execute_arbitrage(self.opportunity('BTC')))
        finally:
            persisted.set()
        self.assertEqual(reads, ['lighter'])
        self.assertEqual(proof_sends, ['lighter'])
        self.assertEqual(self.s.positions[-1].status, 'closed')
        self.assertFalse(self.b.sends)


if __name__ == '__main__':
    unittest.main()
