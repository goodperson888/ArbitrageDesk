import copy
import unittest
from datetime import datetime, timezone

from src.web.history_period import apply_period, period_selection


def row(identity='p', **changes):
    result = dict(id=identity, status='closed', open_time='2026-11-16T17:10:02',
                closed_time='2026-11-23T12:00:00+08:00', hedge_status='paired',
                variational_venue='lighter', lighter_venue='arcus',
                entry_size_variational=1, entry_size_lighter=1,
                variational_side='short', lighter_side='buy',
                entry_price_variational=100, entry_price_lighter=99,
                close_price_variational=101, close_price_lighter=101,
                realized_pnl_usdc=.85,
                accounting_legs={
                    'variational': {'gross_price_pnl_usdc': -1, 'fees_usdc': 0, 'funding_usdc': -.1},
                    'lighter': {'gross_price_pnl_usdc': 2, 'fees_usdc': .1, 'funding_usdc': .05}})
    result.update(changes)
    return result


class HistoryPeriodTests(unittest.TestCase):
    def project(self, rows, args=None, opened=None, **kwargs):
        result = {'closed_positions': copy.deepcopy(rows), 'open_positions': copy.deepcopy(opened or [])}
        period = period_selection(args or {}, datetime(2026, 11, 23, 13, tzinfo=timezone.utc))
        apply_period(result, period, **kwargs)
        return result

    def test_date_presets_include_today_and_beijing_day(self):
        now = datetime(2026, 11, 22, 17, tzinfo=timezone.utc)
        self.assertEqual(period_selection({'date_range': 'today'}, now)['start_date'], '2026-11-23')
        self.assertEqual(period_selection({'date_range': '7d'}, now)['start_date'], '2026-11-17')
        self.assertEqual(period_selection({'date_range': '30d'}, now)['start_date'], '2026-10-25')

    def test_invalid_custom_dates_are_rejected(self):
        for args in ({'date_range': 'bad'}, {'date_range': 'custom'},
                     {'date_range': 'custom', 'start_date': '2026-02-30', 'end_date': '2026-11-23'},
                     {'date_range': 'custom', 'start_date': '2026-11-24', 'end_date': '2026-11-23'}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                period_selection(args)

    def test_close_dates_use_beijing_and_both_day_boundaries(self):
        stamps = ['2026-11-22T15:59:59Z', '2026-11-22T16:00:00Z',
                  '2026-11-23T23:59:59', '2026-11-23T16:00:00Z']
        result = self.project([row(str(i), closed_time=t) for i, t in enumerate(stamps)], {'date_range': 'today'})
        self.assertEqual([r['id'] for r in result['closed_positions']], ['1', '2'])
        self.assertAlmostEqual(result['period_summary']['net_pnl_usdc'], 1.7)

    def test_missing_close_time_is_not_replaced_with_entry_time(self):
        old = row(closed_time=None)
        scoped = self.project([old], {'date_range': '7d'})
        self.assertEqual(scoped['closed_positions'], [])
        self.assertEqual(scoped['period']['undated_closed_count'], 1)
        self.assertEqual(len(self.project([old])['closed_positions']), 1)

    def test_open_exposure_stays_visible_and_out_of_realized_total(self):
        opened = dict(id='old-open', status='open', open_time='2026-10-01T00:00:00', unrealized_pnl_usdc=-10)
        result = self.project([row()], {'date_range': 'today'}, [opened])
        self.assertEqual(result['open_positions'], [opened])
        self.assertEqual(result['period_summary']['unrealized_pnl_usdc'], -10)
        self.assertAlmostEqual(result['period_summary']['net_pnl_usdc'], .85)

    def test_platform_breakdown_reconciles_fees_funding_and_net(self):
        source = row()
        before = copy.deepcopy(source)
        result = self.project([source])
        stats = result['period_summary']
        parts = {p['venue']: p for p in stats['by_venue']}
        self.assertEqual(parts['lighter']['net_pnl_usdc'], -1.1)
        self.assertEqual(parts['arcus']['net_pnl_usdc'], 1.95)
        self.assertEqual(parts['lighter']['fees_usdc'], 0)
        self.assertEqual(parts['arcus']['funding_usdc'], .05)
        self.assertAlmostEqual(sum(p['net_pnl_usdc'] for p in parts.values()), stats['net_pnl_usdc'])
        self.assertEqual(stats['unallocated_count'], 0)
        self.assertEqual(source, before)

    def test_pending_subtotal_is_not_counted_as_settled_profit(self):
        pending = row('pending', realized_pnl_usdc=None, accounting_subtotal_usdc=100)
        result = self.project([row(), pending])['period_summary']
        self.assertIsNone(result['net_pnl_usdc'])
        self.assertEqual(result['known_net_pnl_usdc'], .85)
        empty = self.project([], history_errors=True)['period_summary']
        self.assertIsNone(empty['known_net_pnl_usdc'])
        self.assertIsNone(empty['total_profit_usdc'])
        self.assertEqual(result['pending_count'], 1)
        self.assertEqual(result['by_venue'][0]['order_count'], 1)
        self.assertIsNone(self.project([pending])['period_summary']['known_net_pnl_usdc'])

    def test_provisional_fee_string_components_do_not_become_zero(self):
        provisional = row(realized_pnl_usdc=None, provisional_pnl_usdc=.85,
                          provisional_fees_usdc=.1,
                          recovered_close_fills={'lighter': {'fee_components': [
                              {'order_id': 'open', 'fees_usdc': '.04'}, {'order_id': 'close', 'fees_usdc': None}]}},
                          fee_estimates=[{'venue': 'arcus', 'order_id': 'close', 'fees_usdc': .06}])
        provisional['accounting_legs']['lighter']['fees_usdc'] = None
        result = self.project([provisional])
        stats = result['period_summary']
        self.assertEqual(stats['provisional_count'], 1)
        self.assertEqual(stats['pending_count'], 0)
        self.assertEqual(stats['net_pnl_usdc'], .85)
        part = next(p for p in stats['by_venue'] if p['venue'] == 'arcus')
        self.assertEqual(part['fees_usdc'], .1)
        self.assertEqual(part['provisional_count'], 1)

    def test_legacy_total_without_leg_evidence_stays_unallocated(self):
        result = self.project([row(accounting_legs={})])['period_summary']
        self.assertEqual(result['net_pnl_usdc'], .85)
        self.assertEqual(result['unallocated_net_pnl_usdc'], .85)
        self.assertEqual(result['unallocated_count'], 1)
        self.assertTrue(all(p['net_pnl_usdc'] is None for p in result['by_venue']))
        self.assertTrue(all(p['known_net_pnl_usdc'] is None for p in result['by_venue']))

    def test_conflicting_leg_net_does_not_override_order_net(self):
        book = self.project([row(realized_pnl_usdc=5)])
        result = book['period_summary']
        self.assertEqual(result['unallocated_net_pnl_usdc'], 5)
        self.assertTrue(all(p['net_pnl_usdc'] is None for p in result['by_venue']))
        self.assertFalse(book['closed_positions'][0]['pnl_by_venue_reconciled'])

    def test_rollback_losses_are_counted_once_and_no_fake_second_leg(self):
        rollback = row(hedge_status='single_leg_recovered', entry_size_lighter=0, realized_pnl_usdc=-1.1)
        result = self.project([rollback])
        stats = result['period_summary']
        self.assertEqual(stats['total_loss_usdc'], -1.1)
        self.assertEqual(stats['total_profit_usdc'], 0)
        self.assertEqual(stats['single_leg_recovered_count'], 1)
        self.assertEqual([p['venue'] for p in stats['by_venue']], ['lighter'])

    def test_whole_filtered_book_is_aggregated_before_pagination(self):
        stats = self.project([row(str(i)) for i in range(45)])['period_summary']
        self.assertEqual(stats['closed_count'], 45)
        self.assertEqual(stats['net_pnl_usdc'], 38.25)

    def test_empty_and_failed_history_are_distinct(self):
        self.assertEqual(self.project([])['period_summary']['net_pnl_usdc'], 0)
        result = self.project([row()], history_errors=True)['period_summary']
        self.assertIsNone(result['net_pnl_usdc'])
        self.assertTrue(result['history_incomplete'])
        self.assertEqual(result['known_net_pnl_usdc'], .85)

    def test_other_fills_follow_occurrence_date_and_grid_lifetime_is_hidden(self):
        book = {'closed_positions': [], 'grid_cycles': [{'realized_pnl_usdc': 999}],
                'other_fills': [{'timestamp': '2026-11-23T12:00:00Z'}, {'timestamp': None}]}
        apply_period(book, period_selection({'date_range': 'custom', 'start_date': '2026-11-23', 'end_date': '2026-11-23'}))
        self.assertEqual(len(book['other_fills']), 1)
        self.assertEqual(book['grid_cycles'], [])


if __name__ == '__main__':
    unittest.main()
