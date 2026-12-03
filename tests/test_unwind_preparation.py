"""Offline barriers cover initial unwind overlap and durable checkpoints."""
from dataclasses import asdict
from datetime import datetime
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from src.execution.close_scheduler import finish_close
from src.strategy.arbitrage_strategy import ArbitrageStrategy, Position
import test_parallel_close as fixtures


class PreparedTrader(fixtures.Trader):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.read_started = threading.Event()
        self.prepared = self.proof_sends = 0
        self.fresh_checks = 0
        self.before_read = None

    def prepare_close_retry(self, symbol, side, size):
        self.prepared += 1
        self.read_started.set()
        if self.before_read:
            self.before_read()
        return self.position_snapshot(symbol), (self, symbol, side, size)

    def close_position_from_proof(self, symbol, side, size, *, proof, quote, **kwargs):
        assert proof == (self, symbol, side, size)
        assert quote['symbol'] == symbol and quote['size'] == size
        self.proof_sends += 1
        return super().close_position(symbol, side, size, **kwargs)

    def close_position(self, symbol, side, size, **kwargs):
        self.fresh_checks += 1
        if self.qty < size:
            return dict(confirmed=True, submitted=False, status='rejected', filled_size=0)
        return super().close_position(symbol, side, size, **kwargs)


class UnwindPreparationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.a = PreparedTrader('lighter', 'short', 2)
        self.b = PreparedTrader('arcus', 'long', 0)
        self.path = Path(self.tmp.name) / 'state.json'
        self.s = ArbitrageStrategy({'mode': 'live', 'state_path': str(self.path)}, self.a, self.b)
        from src.api_v2.center_statistics import close_service
        self.addCleanup(close_service, self.s.market_history)
        self.addCleanup(self.s.close_diagnostics.writer.flush, 1)
        self.p = Position('PUMP', 'short', 'buy', 2, 0, 102, 100, datetime.now(),
                          status='hedging', entry_size_variational=2,
                          variational_venue='lighter', lighter_venue='arcus')
        self.s.positions.append(self.p)

    def test_initial_account_read_overlaps_rollback_save_and_both_intents_remain_durable(self):
        saved, save = threading.Event(), self.s._save
        owner, writers = threading.get_ident(), []
        self.a.before_read = lambda: self.assertTrue(saved.wait(1), 'account read blocked local persistence')
        record = self.s._record_route_rollback
        def bookkeeping(position):
            self.assertTrue(self.a.read_started.wait(1), 'account read started after bookkeeping')
            return record(position)
        def persist():
            writers.append(threading.get_ident())
            save()
            saved.set()
        def sent():
            p = json.loads(self.path.read_text())['positions'][0]
            self.assertEqual(p['status'], 'closing')
            self.assertEqual(p['entry_size_variational'], 2)
            self.assertTrue(p['entry_rollback_recorded'])
            self.assertEqual(p['close_order_results']['variational']['status'], 'submitting')
            self.assertEqual(p['close_attempts'], {'variational': 1})
        self.a.on_close = sent
        with patch.object(self.s, '_save', side_effect=persist), \
                patch.object(self.s, '_record_route_rollback', side_effect=bookkeeping):
            self.assertFalse(self.s._unwind(self.p, category='edge'))
        self.assertEqual(self.p.status, 'closed')
        self.assertEqual((self.a.prepared, self.a.snapshot_reads, self.a.proof_sends), (1, 1, 1))
        self.assertEqual(self.b.prepared, 0, 'flat leg acquired unnecessary account data')
        self.assertEqual(set(writers), {owner})

    def test_both_known_entry_fills_prefetch_concurrently(self):
        self.p.lighter_size = self.p.entry_size_lighter = self.b.qty = 1
        barrier = threading.Barrier(2)
        self.a.before_read = self.b.before_read = lambda: barrier.wait(1)
        self.assertFalse(finish_close(self.s._entry_unwind_close_steps(self.p, category='partial_fill')))
        self.assertEqual((self.a.proof_sends, self.b.proof_sends), (1, 1))
        self.assertEqual(self.p.status, 'closed')
        self.assertEqual((self.a.calls[0]['size'], self.b.calls[0]['size']), (2, 1))

    def test_changed_account_is_not_authorized_by_prefetched_data(self):
        self.a.qty = 1
        self.assertFalse(self.s._unwind(self.p, category='edge'))
        self.assertEqual(self.a.calls, [])
        self.assertEqual(self.p.status, 'reconcile_required')
        self.assertIn('剩余敞口不符', self.s.halted_reason)

    def test_prefetch_failure_falls_back_to_fresh_validation_without_pausing_recovery(self):
        self.a.before_read = lambda: (_ for _ in ()).throw(TimeoutError('fixture'))
        self.assertFalse(self.s._unwind(self.p, category='edge'))
        self.assertEqual((self.a.proof_sends, self.a.fresh_checks), (0, 1))
        self.assertEqual(len(self.a.calls), 1)
        self.assertEqual(self.p.status, 'closed')

    def test_unknown_close_receipt_still_blocks_before_any_account_prefetch_or_resend(self):
        self.p.close_attempts = {'variational': 1}
        self.p.close_order_results = {'variational': {'confirmed': False, 'status': 'unknown'}}
        self.assertFalse(self.s._unwind(self.p, category='edge'))
        self.assertEqual((self.a.prepared, self.a.fresh_checks, self.a.proof_sends), (0, 0, 0))
        self.assertFalse(self.a.calls)
        self.assertIn('终态未确认', self.s.halted_reason)

    def test_aggregate_account_matches_real_adapter_even_when_peer_uses_opposite_route_slot(self):
        c = PreparedTrader('lighter_rh', 'long', 3)
        self.s._route_trader_pairs = [(self.a, self.b), (c, self.a)]
        peer = Position('PUMP', 'long', 'sell', 3, 3, 100, 102, datetime.now(), status='open',
                        variational_venue='lighter_rh', lighter_venue='lighter')
        self.s.positions.append(peer)
        self.a.qty = 5
        self.assertFalse(self.s._unwind(self.p, category='edge'))
        self.assertEqual(self.p.status, 'closed')
        self.assertEqual(self.a.qty, 3)
        self.assertEqual((peer.variational_size, peer.lighter_size), (3, 3))
        self.assertEqual((self.b.prepared, c.prepared), (0, 0))

    def test_state_encoding_preserves_all_fields_without_copying_history(self):
        self.p.entry_target = {'channel': {'points': [{'value': 1, 'label': '上下沿'}]}}
        expected = json.loads(json.dumps(asdict(self.p), default=lambda v: v.isoformat()))
        with patch('src.strategy.arbitrage_strategy.asdict', side_effect=AssertionError('deep copy')):
            self.s._save()
        self.assertEqual(json.loads(self.path.read_text())['positions'][0], expected)
        self.p.entry_target['channel']['points'][0]['value'] = 2
        self.s._save()
        self.assertEqual(json.loads(self.path.read_text())['positions'][0]['entry_target']
                         ['channel']['points'][0]['value'], 2, 'history cache concealed an edit')

    def test_failed_encoding_leaves_last_durable_state_intact(self):
        self.s._save()
        original = self.path.read_bytes()
        self.p.entry_target = {'invalid': float('nan')}
        with self.assertRaises(ValueError):
            self.s._save()
        self.assertEqual(self.path.read_bytes(), original)

    def test_failed_close_intent_checkpoint_prevents_both_submissions(self):
        save = self.s._save
        def checkpoint():
            if self.p.close_attempts:
                raise OSError('fixture durable intent failure')
            return save()
        with patch.object(self.s, '_save', side_effect=checkpoint), self.assertRaises(OSError):
            self.s._unwind(self.p, category='edge')
        self.assertFalse(self.a.calls + self.b.calls)


if __name__ == '__main__':
    unittest.main()
