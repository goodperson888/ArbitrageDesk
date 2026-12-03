"""Offline venue evidence and shared collateral, with no leverage-setting calls."""
import unittest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch

import test_account_snapshots as fixtures
from src.arcus.execution import ArcusClient
from src.execution.entry_margin import EntryMargin, margin_fraction
from src.execution.entry_scheduler import EntryBatch, EntryTask, _task


class EntryMarginTests(unittest.TestCase):
    setUp = fixtures.AccountAdapterTests.setUp
    attach = fixtures.AccountAdapterTests.attach

    def lighter(self, fraction='20.00', mode=0, balance='10'):
        adapter = fixtures.AccountAdapterTests.lighter(self, positions=[dict(
            market_id=1, position='0', initial_margin_fraction=fraction, margin_mode=mode)])
        self.account['available_balance'] = balance
        return adapter

    def arcus(self, fraction='.2', outside=False, off_hours='.4', balance='10'):
        adapter = fixtures.AccountAdapterTests.arcus(self)
        adapter.client.account.return_value = {'freeCollateral': balance}
        original = adapter.client.market.side_effect
        adapter.client.market.side_effect = lambda symbol: dict(original(symbol),
            initial_margin_fraction=fraction, off_hours_initial_margin_fraction=off_hours,
            is_outside_rth=outside)
        return adapter

    def test_both_venues_can_open_more_notional_than_collateral_using_existing_snapshot(self):
        for factory in (self.lighter, self.arcus):
            with self.subTest(venue=factory.__name__):
                adapter = factory(); self.attach(adapter)
                with patch.object(adapter, 'read_entry_account_state', side_effect=AssertionError('extra GET')):
                    with self.history.execution_scope('margin-entry'):
                        size = adapter.precheck_order('BTC', .4, 'buy', allow_resize=True,
                            reference_price=100, quantity_step='.001', cost_bps=10)
                        self.assertEqual(size, Decimal('.4'))
                        self.assertAlmostEqual(adapter.entry_capital_evidence()['collateral_required_usdc'], 8.04)
                        self.assertTrue(adapter.consume_entry_precheck('BTC', size, 'buy', {'bid': 99, 'ask': 100}))
                        adapter.release_entry_precheck()
                if factory == self.lighter:
                    adapter.public.client.get.assert_called_once_with('/api/v1/account',
                        {'by': 'index', 'value': 7, 'active_only': False}, 0)
                    adapter.public.get_market_risk.assert_not_called()
                    adapter.bridge.call.assert_called_once_with('active_orders', None)
                else:
                    adapter.client.account.assert_called_once_with()
                    adapter.client.submit.assert_not_called()

    def test_resizing_and_expired_proof_fallback_apply_collateral_reserve(self):
        for factory in (self.lighter, self.arcus):
            with self.subTest(venue=factory.__name__):
                adapter = factory(); cache = self.attach(adapter)
                with self.history.execution_scope('reserved'):
                    size = adapter.precheck_order('BTC', 2, 'buy', allow_resize=True,
                        reference_price=100, quantity_step='.001', cost_bps=10,
                        capital_policy=dict(capital_reserve_percent=20))
                    self.assertEqual(size, Decimal('.398'))
                    # The normal validation fallback must keep this same
                    # reserve and use the fresh venue rule, never target 5x.
                    adapter.validate_order('BTC', '.39', side='buy', account_state=cache.get()[0])
                    with self.assertRaisesRegex(ValueError, '保证金'):
                        adapter.validate_order('BTC', '.41', side='buy', account_state=cache.get()[0])
                    adapter.release_entry_precheck()

    def test_proof_cannot_authorize_price_that_exceeds_collateral_including_existing_costs(self):
        for factory in (self.lighter, self.arcus):
            with self.subTest(venue=factory.__name__):
                adapter = factory(); self.attach(adapter)
                with self.history.execution_scope('price-change'):
                    size = adapter.precheck_order('BTC', 2, 'buy', allow_resize=True,
                        reference_price=100, quantity_step='.001', cost_bps=10)
                    self.assertEqual(size, Decimal('.497'))
                    self.assertFalse(adapter.consume_entry_precheck('BTC', size, 'buy', {'bid': 101, 'ask': 102}))
                    adapter.release_entry_precheck()

    def test_missing_invalid_or_isolated_rules_keep_one_times_capacity(self):
        factories = []
        for value in (None, '', '0', '-.2', 'NaN', 'Infinity', True):
            factories.extend((lambda v=value: self.lighter(fraction=v), lambda v=value: self.arcus(fraction=v)))
        factories.append(lambda: self.lighter(mode=1))
        for index, factory in enumerate(factories):
            with self.subTest(case=index):
                adapter = factory(); self.attach(adapter)
                with self.history.execution_scope('unknown-margin'):
                    size = adapter.precheck_order('BTC', 2, 'buy', allow_resize=True,
                        reference_price=100, quantity_step='.001', cost_bps=10)
                    self.assertEqual(size, Decimal('.099'))
                    adapter.release_entry_precheck()

    def test_arcus_session_rule_is_retained_and_uses_higher_off_hours_requirement(self):
        adapter = self.arcus(outside=True)
        self.assertEqual(adapter.entry_margin('BTC', {}).fraction, Decimal('.4'))
        adapter = self.arcus(outside=None)
        self.assertEqual(adapter.entry_margin('BTC', {}).fraction, Decimal('.4'))
        adapter = self.arcus(outside=False)
        self.assertEqual(adapter.entry_margin('BTC', {}).fraction, Decimal('.2'))
        client = ArcusClient.__new__(ArcusClient)
        client._markets, client._markets_at = {}, 0
        client._get = Mock(return_value={'markets': [dict(marketDisplayName='BTC-USD', marketId=1,
            initialMarginFraction='.2', offHoursInitialMarginFraction='.4', isOutsideRth=True)]})
        self.assertEqual(client.market('BTC')['initial_margin_fraction'], '.2')
        self.assertEqual(client.market('BTC')['off_hours_initial_margin_fraction'], '.4')
        self.assertIs(client.market('BTC')['is_outside_rth'], True)
        client._get.assert_called_once_with('/v1/markets')

    def test_lighter_market_default_uses_bps_and_does_not_make_risk_or_account_calls(self):
        adapter = self.lighter()
        market = dict(market_id=1, default_initial_margin_fraction=2000, min_initial_margin_fraction=1000)
        self.assertEqual(adapter.entry_margin('BTC', {'account': {'positions': []}}, market=market).fraction, Decimal('.2'))
        self.assertEqual(adapter.entry_margin('BTC', {'account': {'positions': []}}, market={'market_id': 1}).fraction, 1)
        adapter.public.client.get.assert_not_called()
        adapter.public.get_market_risk.assert_not_called()
        with self.assertRaisesRegex(ValueError, '设置重复'):
            adapter.entry_margin('BTC', {'account': {'positions': [{'market_id': 1}, {'market_id': 1}]}}, market=market)

    def test_different_market_requirements_share_collateral_instead_of_nominal_dollars(self):
        adapter = self.lighter()
        self.account['positions'].append(dict(market_id=2, position='0', initial_margin_fraction='50', margin_mode=0))
        self.attach(adapter)
        batch = EntryBatch(SimpleNamespace(), lambda: False)
        first, second = [EntryTask(batch, {}, execution_id=name) for name in ('first', 'second')]
        batch.tasks.extend((first, second))
        for task, symbol, expected in ((first, 'BTC', '.4'), (second, 'SUI', '.04')):
            token = _task.set(task)
            try:
                with self.history.execution_scope(task.execution_id):
                    size = adapter.precheck_order(symbol, '.4', 'buy', allow_resize=True,
                        reference_price=100, quantity_step='.001')
                    self.assertEqual(size, Decimal(expected))
                    self.assertTrue(adapter.consume_entry_precheck(symbol, size, 'buy', {'bid': 99, 'ask': 100}))
                    adapter.release_entry_precheck()
            finally:
                _task.reset(token)
        self.assertEqual(first.funds[id(adapter)], Decimal(8))
        self.assertEqual(second.funds[id(adapter)], Decimal(2))
        self.assertEqual(sum(task.funds[id(adapter)] for task in batch.tasks), Decimal(10))

    def test_unknown_fraction_never_becomes_configured_leverage(self):
        for invalid in ('NaN', 'Infinity', 0, -.2, True, None, ''):
            self.assertEqual(margin_fraction(invalid), 1)
        self.assertEqual(margin_fraction('20.00', scale=100), Decimal('.2'))
        for fraction, costs in (('0', 0), ('.2', -1), ('NaN', 0)):
            with self.assertRaises(ValueError):
                EntryMargin(fraction, costs)
