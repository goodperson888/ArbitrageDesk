"""Verified contract identities must not depend on every catalog refresh."""
from datetime import datetime
import unittest
from unittest.mock import Mock, patch

import httpx

from src.common.market_data import MarketDataError
from src.lighter.api_trader import LighterApiTrader
from src.lighter.execution import LighterExecutionAdapter


class MarketIdentityCacheTests(unittest.TestCase):
    def setUp(self):
        self.public = LighterApiTrader(session=Mock())
        self.public.client.get = Mock(return_value=({'order_books': [
            {'symbol': 'BTC', 'market_id': 1, 'market_type': 'perp', 'taker_fee': '0.01'},
            {'symbol': 'ETH', 'market_id': 2, 'market_type': 'perp'},
        ]}, 'first'))

    def test_account_identity_survives_catalog_outage_without_caching_dynamic_fields(self):
        self.public.get_markets()
        self.public.client.get.side_effect = httpx.ConnectTimeout('offline')
        market, observed = self.public.get_market('BTC', identity_only=True)
        self.assertEqual(market, {'symbol': 'BTC', 'market_id': 1})
        self.assertEqual(observed, 'first')
        self.assertEqual(self.public.client.get.call_count, 1)
        # Order preparation and pricing still require the regular catalog.
        with self.assertRaises(httpx.ConnectTimeout):
            self.public.get_market('BTC')

    def test_cold_unknown_or_expired_identity_requires_successful_catalog(self):
        for mode in ('cold', 'unknown', 'expired'):
            with self.subTest(mode=mode):
                if mode == 'unknown':
                    self.public.client.get.side_effect = None
                    self.public.get_markets()
                if mode == 'expired':
                    with patch('src.lighter.api_trader.time.monotonic', return_value=100.):
                        self.public.client.get.side_effect = None
                        self.public.get_markets()
                    symbol = 'BTC'
                else:
                    symbol = 'NEW'
                self.public.client.get.side_effect = httpx.ConnectTimeout('offline')
                with patch('src.lighter.api_trader.time.monotonic', return_value=3701.):
                    with self.assertRaises(httpx.ConnectTimeout):
                        self.public.get_market(symbol, identity_only=True, request_timeout=2.)

    def test_repeated_catalog_cache_hits_do_not_extend_identity_lifetime(self):
        with patch('src.lighter.api_trader.time.monotonic', return_value=100.):
            self.public.get_markets()
        with patch('src.lighter.api_trader.time.monotonic', return_value=3699.):
            self.public.get_markets()
        self.public.client.get.side_effect = httpx.ConnectTimeout('offline')
        with patch('src.lighter.api_trader.time.monotonic', return_value=3701.):
            with self.assertRaises(httpx.ConnectTimeout):
                self.public.get_market('BTC', identity_only=True)

    def test_fresh_catalog_updates_and_removes_identities_without_cross_venue_reuse(self):
        self.public.get_markets()
        self.public.client.get.return_value = ({'order_books': [
            {'symbol': 'BTC', 'market_id': 9, 'market_type': 'perp'}]}, 'second')
        self.public.get_markets()
        self.assertEqual(self.public.get_market('BTC', identity_only=True)[0]['market_id'], 9)
        with self.assertRaises(MarketDataError):
            self.public.get_market('ETH', identity_only=True)
        rh = LighterApiTrader(session=Mock())
        rh.client.get = Mock(side_effect=httpx.ConnectTimeout('offline'))
        with self.assertRaises(httpx.ConnectTimeout):
            rh.get_market('BTC', identity_only=True)

    def test_invalid_identities_are_not_reused(self):
        for market_id in (True, -1, None, '1'):
            self.public.client.get.return_value = ({'order_books': [
                {'symbol': 'BAD', 'market_type': 'perp', 'market_id': market_id}]}, str(market_id))
            with self.assertRaises(MarketDataError):
                self.public.get_market('BAD', identity_only=True)

    def test_real_account_and_funding_readers_skip_failed_catalog_after_warmup(self):
        self.public.get_markets()
        requests = []
        def read(path, *args, **kwargs):
            requests.append(path)
            if path == '/api/v1/orderBooks':
                raise httpx.ConnectTimeout('offline')
            self.assertEqual(path, '/api/v1/account')
            return {'accounts': [{'account_index': 7, 'positions': [
                {'market_id': 1, 'position': '2', 'sign': 1}]}]}, 'account-now'
        self.public.client.get.side_effect = read
        bridge = Mock()
        bridge.call.return_value = []
        adapter = LighterExecutionAdapter(self.public, bridge, Mock(), 7)
        self.assertEqual(adapter.position_snapshot('BTC')['qty'], 2)
        self.assertEqual(adapter.reconcile_funding('BTC', datetime.now(), datetime.now())['funding_usdc'], 0)
        self.assertEqual(requests, ['/api/v1/account'])
        bridge.call.assert_called_once()
