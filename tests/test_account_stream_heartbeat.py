"""Sparse account streams use real control frames, never invented freshness."""
import json
import unittest
from unittest.mock import Mock, patch
import websocket

from src.lighter.account_feed import LighterAccountFeed


class AccountHeartbeatTests(unittest.TestCase):
    def test_quiet_account_pongs_keep_socket_without_renewing_account_revision(self):
        feed = LighterAccountFeed(7, 'wss://fixture.invalid/stream')
        clock = [100.]
        frames = iter([(100., websocket.ABNF.OPCODE_TEXT, json.dumps(dict(
            type='subscribed/account_all', channel='account_all:7'))),
            (130., websocket.ABNF.OPCODE_PONG, b''),
            (146., None, None), (160., websocket.ABNF.OPCODE_PING, b'ping'),
            (176., None, None), (190., websocket.ABNF.OPCODE_PONG, b''),
            (206., None, None)])
        sock = Mock()
        def recv(**kwargs):
            self.assertEqual(kwargs, dict(control_frame=True))
            at, opcode, raw = next(frames)
            clock[0] = at
            if at == 206.:
                feed.stop()
            if opcode is None:
                raise websocket.WebSocketTimeoutException()
            return opcode, raw
        sock.recv_data.side_effect = recv
        with patch('src.common.live_feed.websocket.create_connection', return_value=sock), \
             patch('src.common.live_feed.time.monotonic', side_effect=lambda: clock[0]), \
             patch('src.common.live_feed.utc_now', side_effect=lambda: str(clock[0])), \
             patch('src.common.live_feed.age_seconds', side_effect=lambda stamp: clock[0]-float(stamp)), \
             patch('src.common.live_feed.request_event'):
            feed._run()
        self.assertIsNone(feed.last_disconnect_at)
        self.assertEqual(feed.reconnects, 0)
        self.assertEqual(feed.revision, 2)  # connect reset + one actual account frame
        self.assertEqual(feed.message_count, 1)
        self.assertEqual(feed.last_message_at, '100.0')
        self.assertEqual(feed.last_control_at, '190.0')
        self.assertGreaterEqual(sock.ping.call_count, 1)
        sock.recv.assert_not_called()

    def test_missing_pong_still_reconnects_dead_account_stream(self):
        feed = LighterAccountFeed(7, 'wss://fixture.invalid/stream')
        clock = [100.]
        sock = Mock()
        def timeout(**kwargs):
            clock[0] += 16
            raise websocket.WebSocketTimeoutException()
        sock.recv_data.side_effect = timeout
        with patch('src.common.live_feed.websocket.create_connection', return_value=sock), \
             patch('src.common.live_feed.time.monotonic', side_effect=lambda: clock[0]), \
             patch('src.common.live_feed.utc_now', side_effect=lambda: str(clock[0])), \
             patch('src.common.live_feed.age_seconds', side_effect=lambda stamp: clock[0]-float(stamp)), \
             patch.object(feed.stop_event, 'wait', return_value=True), \
             patch('src.common.live_feed.request_event'):
            feed._run()
        self.assertFalse(feed.connected)
        self.assertIn('no websocket data for 45 seconds', feed.last_disconnect_reason)
        self.assertIsNone(feed.last_control_at)
        self.assertEqual(feed.message_count, 0)
