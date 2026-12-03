"""Offline evidence that holding marks and size-bound exits share REST depth."""
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import httpx

from src.arcus.execution import ArcusClient, ArcusExecutionAdapter
from src.common.market_data import utc_now
from src.execution.read_trace import ReadTrace, track_read


class ArcusMonitorDepthTests(unittest.TestCase):
    def test_reference_transport_failure_retains_stage_without_private_response(self):
        self.client.http.get.side_effect = httpx.ConnectTimeout('private URL')
        trace = ReadTrace('quote', 'GME', 'arcus')
        with track_read(trace), self.assertRaises(httpx.ConnectTimeout):
            self.adapter.get_position_mark_snapshot('GME')
        self.assertEqual(trace.snapshot()['last_failed_stage'],
                         {'stage': 'reference_quote_rest', 'venue': 'arcus'})
        self.assertNotIn('private', str(trace.snapshot()))
        self.client.http.get.assert_called_once()

    def setUp(self):
        self.client = object.__new__(ArcusClient)
        self.client.base_url, self.client.api_key = 'https://fixture.invalid', 'fixture'
        self.client.rate_limit = Mock()
        self.client._public_cache, self.client._public_cache_lock = {}, threading.RLock()
        self.client._public_key_locks = tuple(threading.RLock() for _ in range(32))
        self.client.market = Mock(side_effect=lambda symbol: {'symbol': symbol+'-USD'})
        self.client.http = Mock()
        self.response = httpx.Response(200, json={
            'bids': [['99', '1'], ['98', '4']], 'asks': [['101', '1'], ['102', '4']]},
            request=httpx.Request('GET', 'https://fixture.invalid/v1/l2Orderbook/GME-USD'))
        self.client.http.get.return_value = self.response
        self.adapter = ArcusExecutionAdapter(self.client, None, 'fixture', enabled=True, fee_bps=0)

    def quote(self):
        with track_read(ReadTrace('grid', 'GME')):
            return self.adapter.get_executable_quote('GME', 2)

    def test_mark_and_sized_exit_share_depth_and_preserve_receipt_time(self):
        mark = self.adapter.get_position_mark_snapshot('GME')
        quote = self.quote()
        self.assertEqual((mark['bid'], mark['ask']), (99, 101))
        self.assertEqual((quote['bid'], quote['ask']), (98, 102))
        self.assertEqual(mark['updated_at'], quote['updated_at'])
        self.client.http.get.assert_called_once()
        self.assertIn('/v1/l2Orderbook/', self.client.http.get.call_args.args[0])
        quote['sizing_book']['bids'][0]['price'] = 1
        self.assertEqual(self.quote()['bid'], 98)

    def test_concurrent_mark_and_exit_make_one_get(self):
        entered, release = threading.Event(), threading.Event()
        def get(*args, **kwargs):
            entered.set()
            if not release.wait(2):
                raise AssertionError('test did not release depth GET')
            return self.response
        self.client.http.get.side_effect = get
        with ThreadPoolExecutor(2) as pool:
            try:
                mark = pool.submit(self.adapter.get_position_mark_snapshot, 'GME')
                self.assertTrue(entered.wait(1))
                quote = pool.submit(self.quote)
            finally:
                release.set()
            self.assertEqual(mark.result()['bid'], 99)
            self.assertEqual(quote.result()['ask'], 102)
        self.client.http.get.assert_called_once()

    def test_monitor_reuse_does_not_extend_foreground_cache_or_observation(self):
        with patch('src.arcus.execution.time.monotonic', return_value=10):
            first = self.adapter.get_position_mark_snapshot('GME')
        with patch('src.arcus.execution.time.monotonic', return_value=10.3):
            reused = datetime.fromisoformat(self.quote()['updated_at'])
            # Only monotonic time advanced in this fixture. The timestamp
            # must move older, rather than extending validity with wall time.
            self.assertGreater((datetime.fromisoformat(first['updated_at'])-reused).total_seconds(), .25)
            self.assertEqual(self.client.http.get.call_count, 1)
            # Ordinary foreground execution still uses its original .2s TTL.
            self.adapter.get_executable_quote('GME', 2)
            self.assertEqual(self.client.http.get.call_count, 2)
        with patch('src.arcus.execution.time.monotonic', return_value=10.9):
            self.quote()
            self.assertEqual(self.client.http.get.call_count, 3)

    def test_fresh_size_covered_stream_needs_no_rest(self):
        self.adapter._reference_feed = Mock()
        self.adapter._reference_feed.snapshot.return_value = dict(
            bid=99, ask=101, bid_size=3, ask_size=3, updated_at=utc_now(), source='arcus_websocket')
        self.assertEqual(self.adapter.get_position_mark_snapshot('GME')['bid'], 99)
        self.assertEqual(self.quote()['bid'], 99)
        self.client.http.get.assert_not_called()

    def test_insufficient_depth_remains_rejected(self):
        self.adapter.get_position_mark_snapshot('GME')
        with self.assertRaisesRegex(ValueError, '可见深度不足'):
            with track_read(ReadTrace('grid', 'GME')):
                self.adapter.get_executable_quote('GME', 6)
        self.client.http.get.assert_called_once()

    def test_zero_quantity_levels_are_not_reference_prices(self):
        with patch.object(self.client, 'orderbook', return_value=dict(
                fetched_at=utc_now(), bids=[{'price': 105, 'size': 0}, {'price': 99, 'size': 1}],
                asks=[{'price': 90, 'size': 0}, {'price': 101, 'size': 1}])):
            mark = self.adapter.get_position_mark_snapshot('GME')
        self.assertEqual((mark['bid'], mark['ask']), (99, 101))

    def test_stale_or_crossed_depth_cannot_be_a_valid_mark(self):
        old = (datetime.now(timezone.utc)-timedelta(seconds=3)).isoformat()
        with patch.object(self.client, 'orderbook', return_value=dict(
                fetched_at=old, bids=[{'price': 99, 'size': 1}], asks=[{'price': 101, 'size': 1}])):
            with self.assertRaisesRegex(ValueError, '过期'):
                self.adapter.get_position_mark_snapshot('GME')
        with patch.object(self.client, 'orderbook', return_value=dict(
                fetched_at=utc_now(), bids=[{'price': 102, 'size': 1}], asks=[{'price': 101, 'size': 1}])):
            with self.assertRaisesRegex(ValueError, '盘口无效'):
                self.adapter.get_position_mark_snapshot('GME')
        with patch.object(self.client, 'orderbook', return_value=dict(
                fetched_at=utc_now(), bids=[], asks=[])):
            with self.assertRaisesRegex(ValueError, '盘口无效'):
                self.adapter.get_position_mark_snapshot('GME')

    def test_shared_429_does_not_send_another_reference_request(self):
        from src.common.rate_limit import RateLimitError
        self.client.rate_limit.check.side_effect = RateLimitError(40)
        with self.assertRaises(RateLimitError):
            self.adapter.get_position_mark_snapshot('GME')
        with self.assertRaises(RateLimitError):
            self.quote()
        self.client.http.get.assert_not_called()


if __name__ == '__main__':
    unittest.main()
