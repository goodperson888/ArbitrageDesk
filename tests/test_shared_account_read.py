"""Passive sharing cannot reuse evidence across a signed account mutation."""
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

from src.common.read_gateway import GatewayChallengeError
from src.execution.shared_account_read import SharedAccountRead
from src.lighter.execution import LighterExecutionAdapter


class SharedAccountReadTests(unittest.TestCase):
    def test_inflight_reads_share_one_request_and_isolate_projected_data(self):
        shared = SharedAccountRead()
        entered, release = threading.Event(), threading.Event()
        def read():
            entered.set()
            self.assertTrue(release.wait(2))
            return {'positions': [1]}, 'observed'
        reader = Mock(side_effect=read)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(shared.read, reader)
            self.assertTrue(entered.wait(1))
            second = pool.submit(shared.read, reader)
            release.set()
            a, b = first.result(2), second.result(2)
        a[0]['positions'].clear()
        self.assertEqual(b, ({'positions': [1]}, 'observed'))
        self.assertEqual(reader.call_count, 1)

    def test_cache_lifetime_starts_before_request_not_after_slow_response(self):
        shared = SharedAccountRead()
        reader = Mock(return_value=({}, 'old'))
        with patch('src.execution.shared_account_read.time.monotonic', return_value=10):
            shared.read(reader)
        with patch('src.execution.shared_account_read.time.monotonic', return_value=10.4):
            shared.read(reader)
        with patch('src.execution.shared_account_read.time.monotonic', return_value=10.6):
            shared.read(reader)
        self.assertEqual(reader.call_count, 2)

    def test_mutation_blocks_reads_and_discards_inflight_evidence(self):
        shared = SharedAccountRead()
        entered, release = threading.Event(), threading.Event()
        def read():
            entered.set()
            self.assertTrue(release.wait(2))
            return {}, 'before-order'
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(shared.read, read)
            self.assertTrue(entered.wait(1))
            with shared.mutation():
                with self.assertRaisesRegex(ValueError, '执行中'):
                    shared.read(Mock())
            release.set()
            with self.assertRaisesRegex(ValueError, '状态已变化'):
                future.result(2)
        reader = Mock(return_value=({}, 'after-order'))
        self.assertEqual(shared.read(reader)[1], 'after-order')
        with shared.mutation():
            pass
        shared.read(reader)
        self.assertEqual(reader.call_count, 2)

    def test_failures_are_shared_and_honor_gateway_backoff(self):
        shared = SharedAccountRead()
        reader = Mock(side_effect=GatewayChallengeError())
        for tick in (10, 12, 39):
            with patch('src.execution.shared_account_read.time.monotonic', return_value=tick):
                with self.assertRaises(GatewayChallengeError):
                    shared.read(reader)
        self.assertEqual(reader.call_count, 1)
        with patch('src.execution.shared_account_read.time.monotonic', return_value=40):
            with self.assertRaises(GatewayChallengeError):
                shared.read(reader)
        self.assertEqual(reader.call_count, 2)

    def adapter(self):
        public = Mock()
        public.get_market.side_effect = lambda symbol, **kw: ({'market_id': {'BTC': 1, 'ETH': 2}[symbol]}, 'catalog')
        public.client.get.return_value = ({'accounts': [{'account_index': 7, 'positions': [
            {'market_id': 1, 'position': '2', 'sign': 1},
            {'market_id': 2, 'position': '3', 'sign': -1}]}]}, 'observed')
        return LighterExecutionAdapter(public, Mock(), Mock(), 7), public

    def test_monitor_projects_shared_account_but_retry_reads_remain_fresh(self):
        adapter, public = self.adapter()
        btc, eth = adapter.monitor_position_snapshot('BTC'), adapter.monitor_position_snapshot('ETH')
        self.assertEqual((btc['qty'], btc['side'], eth['qty'], eth['side']), (2, 'long', 3, 'short'))
        self.assertEqual(btc['fetched_at'], eth['fetched_at'])
        self.assertEqual(public.client.get.call_count, 1)
        adapter.position_snapshot('BTC')
        self.assertEqual(public.client.get.call_count, 2)
        other, other_public = self.adapter()
        other.monitor_position_snapshot('BTC')
        self.assertEqual(other_public.client.get.call_count, 1)

    def test_unknown_collection_or_account_cannot_be_reported_flat(self):
        adapter, _ = self.adapter()
        for payload in ({}, {'accounts': []}, {'accounts': [None]},
                        {'accounts': [{'account_index': 8, 'positions': []}]},
                        {'accounts': [{'account_index': 7}]},
                        {'accounts': [{'account_index': 7, 'positions': [None]}]},
                        {'accounts': [{'account_index': 7, 'positions': [{'market_id': 1}]}]}):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                adapter._project_position(payload, 'now', 1)
        self.assertEqual(adapter._project_position(
            {'accounts': [{'account_index': 7, 'positions': []}]}, 'now', 1)['qty'], 0)

    def test_real_adapter_mutation_invalidates_passive_cache(self):
        adapter, public = self.adapter()
        adapter.monitor_position_snapshot('BTC')
        with adapter.account_mutation():
            with self.assertRaisesRegex(ValueError, '执行中'):
                adapter.monitor_position_snapshot('ETH')
        adapter.monitor_position_snapshot('ETH')
        self.assertEqual(public.client.get.call_count, 2)
