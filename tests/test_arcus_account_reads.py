"""Concurrent account GETs share transport, never completed or raced evidence."""
import threading
import time
import httpx
import unittest
from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from types import SimpleNamespace
from unittest.mock import Mock, patch

from src.arcus.execution import ArcusClient, ArcusExecutionAdapter, _AccountReadFlights, _ArcusWebSocket
from src.common.rate_limit import RateLimitError
from src.execution.read_trace import ReadTrace, track_read
from src.execution.telemetry import safe_reason


class ArcusAccountReadTests(unittest.TestCase):
    def test_shared_wait_timeout_keeps_original_request_and_names_the_failed_stage(self):
        entered, release = threading.Event(), threading.Event()
        reader = Mock(return_value={'positions': []})
        def blocked():
            entered.set()
            self.assertTrue(release.wait(2))
            return reader()
        with ThreadPoolExecutor(1) as pool:
            owner = pool.submit(self.reads.read_monitor, '/positions', blocked, self.token)
            try:
                self.assertTrue(entered.wait(1))
                pending = next(iter(self.reads.pending.values()))[0]
                trace = ReadTrace('account', 'GME', 'arcus')
                with patch.object(pending, 'result', side_effect=FutureTimeoutError), track_read(trace):
                    with self.assertRaisesRegex(TimeoutError, '等待共享账户读取超时') as error:
                        self.reads.read_monitor('/positions', reader, self.token)
                self.assertEqual(safe_reason(error.exception), str(error.exception))
                self.assertEqual(trace.snapshot()['last_failed_stage'],
                                 {'stage': 'account_shared_wait', 'venue': 'arcus'})
                self.assertFalse(pending.done())
                self.assertEqual(len(self.reads.pending), 1)
                reader.assert_not_called()
            finally:
                release.set()
            self.assertEqual(owner.result()[0], {'positions': []})
        reader.assert_called_once()
        self.assertFalse(self.reads.pending)

    def test_actual_transport_timeout_is_preserved_with_safe_stage_evidence(self):
        trace = ReadTrace('account', 'GME', 'arcus')
        failure = httpx.ReadTimeout('private account URL and credentials')
        with track_read(trace), self.assertRaises(httpx.ReadTimeout) as error:
            self.reads.read_monitor('/positions', Mock(side_effect=failure), self.token)
        self.assertIs(error.exception, failure)
        self.assertIn('ReadTimeout', safe_reason(failure))
        self.assertNotIn('private', safe_reason(failure))
        self.assertEqual(trace.snapshot()['last_failed_stage'],
                         {'stage': 'account_rest', 'venue': 'arcus'})

    def test_monitor_reuses_one_account_for_symbols_without_renewing_observation_time(self):
        read = Mock(return_value={'positions': [{'symbol': 'GME', 'size': 1}]})
        with patch('src.arcus.execution.time.monotonic', return_value=10):
            first = self.reads.read_monitor('/positions', read, self.token)
        first[0]['positions'][0]['size'] = 99
        with patch('src.arcus.execution.time.monotonic', return_value=10.4):
            second = self.reads.read_monitor('/positions', read, self.token)
        read.assert_called_once()
        self.assertEqual(second[0]['positions'][0]['size'], 1)
        self.assertEqual(first[1], second[1])
        with patch('src.arcus.execution.time.monotonic', return_value=10.6):
            self.reads.read_monitor('/positions', read, self.token)
        self.assertEqual(read.call_count, 2)

    def test_monitor_cache_never_authorizes_later_foreground_read(self):
        read = Mock(side_effect=[{'size': 1}, {'size': 2}])
        self.reads.read_monitor('/positions', read, self.token)
        self.assertEqual(self.reads.read('/positions', read, self.token), {'size': 2})
        self.assertEqual(read.call_count, 2)

    def test_slow_monitor_read_is_not_cached_with_a_new_completion_time(self):
        clock = [10.]
        def read():
            clock[0] += 1
            return {'positions': []}
        reader = Mock(side_effect=read)
        with patch('src.arcus.execution.time.monotonic', side_effect=lambda: clock[0]):
            self.reads.read_monitor('/positions', reader, self.token)
            self.reads.read_monitor('/positions', reader, self.token)
        self.assertEqual(reader.call_count, 2)

    def test_cached_monitor_result_is_invalidated_by_notifications_and_submissions(self):
        read = Mock(return_value={'positions': []})
        self.reads.read_monitor('/positions', read, self.token)
        self.revision += 1
        self.reads.read_monitor('/positions', read, self.token)
        self.reads.invalidate()
        self.reads.read_monitor('/positions', read, self.token)
        self.assertEqual(read.call_count, 3)

    def test_failed_read_cannot_leave_a_reusable_monitor_success(self):
        read = Mock(side_effect=[{'size': 1}, httpx.PoolTimeout('private address'), {'size': 2}])
        clock = [10.]
        with patch('src.arcus.execution.time.monotonic', side_effect=lambda: clock[0]):
            self.reads.read_monitor('/positions', read, self.token)
            with self.assertRaises(httpx.PoolTimeout):
                self.reads.read('/positions', read, self.token)
            with self.assertRaises(httpx.PoolTimeout):
                self.reads.read_monitor('/positions', read, self.token)
            self.assertEqual(read.call_count, 2)
            clock[0] += 5
            self.assertEqual(self.reads.read_monitor('/positions', read, self.token)[0], {'size': 2})

    def test_public_pool_exhaustion_does_not_block_account_reads_or_move_receipt_queries(self):
        with patch('src.arcus.execution.httpx.Client') as transport:
            client = ArcusClient('test', 0, '01'*32, base_url='https://fixture.invalid')
        public, account = Mock(), Mock()
        client.http, client.account_http, client.rate_limit = public, account, Mock()
        public.get.side_effect = httpx.PoolTimeout('saturated public pool')
        account.get.return_value = httpx.Response(200, json={'positions': []},
            request=httpx.Request('GET', 'https://fixture.invalid/v1/positions'))
        self.assertEqual(client.positions(), {'positions': []})
        self.assertEqual(client._get('/v1/account'), {'positions': []})
        self.assertEqual(account.get.call_count, 2)
        with self.assertRaises(httpx.PoolTimeout):
            client.orders()
        with self.assertRaises(httpx.PoolTimeout):
            client._get('/v1/bbo/GME')
        self.assertEqual(account.get.call_count, 2)
        self.assertTrue(all(call.kwargs['trust_env'] is False for call in transport.call_args_list))
        client.close()
        public.close.assert_called_once()
        account.close.assert_called_once()

    def test_monitor_symbol_projection_retains_shared_time_and_rejects_missing_collection(self):
        adapter = object.__new__(ArcusExecutionAdapter)
        adapter.client = Mock()
        stamp = '2026-11-19T08:00:00Z'
        adapter.client.monitor_positions.return_value = ({'positions': [
            {'symbol': 'GME', 'size': 3}, {'symbol': 'WLFI', 'size': -2}]}, stamp)
        self.assertEqual(adapter.monitor_position_snapshot('GME')['qty'], 3)
        result = adapter.monitor_position_snapshot('WLFI')
        self.assertEqual((result['qty'], result['side'], result['fetched_at']), (2, 'short', stamp))
        adapter.client.monitor_positions.return_value = ([{'symbol': 'WLFI', 'size': -2}], stamp)
        self.assertEqual(adapter.monitor_position_snapshot('WLFI')['qty'], 2)
        adapter.client.monitor_positions.return_value = ({}, stamp)
        with self.assertRaisesRegex(ValueError, '持仓集合缺失'):
            adapter.monitor_position_snapshot('GME')

    def setUp(self):
        self.reads = _AccountReadFlights()
        self.revision = 0
        self.token = lambda: self.revision

    def run_overlapping(self, reader):
        entered, release, joined = threading.Event(), threading.Event(), threading.Event()

        class ObservedFuture(Future):
            def result(self, *args, **kwargs):
                if not self.done():
                    joined.set()
                return super().result(*args, **kwargs)

        def blocked():
            entered.set()
            if not release.wait(2):
                raise AssertionError('test did not release account read')
            return reader()

        with patch('src.arcus.execution.Future', ObservedFuture), ThreadPoolExecutor(2) as pool:
            try:
                first = pool.submit(self.reads.read, '/positions', blocked, self.token)
                self.assertTrue(entered.wait(1))
                second = pool.submit(self.reads.read, '/positions', blocked, self.token)
                self.assertTrue(joined.wait(1))
            finally:
                release.set()
            return first, second

    def test_overlapping_positions_make_one_request_and_return_independent_payloads(self):
        read = Mock(return_value={'positions': [{'symbol': 'GME', 'size': 1}]})
        first, second = self.run_overlapping(read)
        read.assert_called_once()
        a, b = first.result(), second.result()
        a['positions'][0]['size'] = 99
        self.assertEqual(b['positions'][0]['size'], 1)
        self.assertFalse(self.reads.pending)

    def test_429_is_shared_without_an_inline_retry_and_next_call_can_recover(self):
        read = Mock(side_effect=RateLimitError(93))
        for future in self.run_overlapping(read):
            with self.assertRaises(RateLimitError):
                future.result()
        read.assert_called_once()
        self.assertFalse(self.reads.pending)
        retry = Mock(return_value={'positions': []})
        self.revision += 1
        self.reads.invalidate()
        with self.assertRaises(RateLimitError):
            self.reads.read('/positions', retry, self.token)
        retry.assert_not_called()
        with patch('src.arcus.execution.time.monotonic', return_value=time.monotonic()+94):
            self.assertEqual(self.reads.read('/positions', retry, self.token), {'positions': []})

    def test_notification_during_inflight_read_cannot_multiply_requests(self):
        entered, release = threading.Event(), threading.Event()
        read = Mock(return_value={'positions': []})
        def blocked():
            entered.set()
            self.assertTrue(release.wait(2))
            return read()
        with ThreadPoolExecutor(2) as pool:
            try:
                first = pool.submit(self.reads.read_monitor, '/positions', blocked, self.token)
                self.assertTrue(entered.wait(1))
                self.revision += 1
                # Enter _read synchronously while the first read is pending.
                # A completed future probe releases the owner after the join.
                pending = next(iter(self.reads.pending.values()))[0]
                original = pending.result
                def join(*args, **kwargs):
                    release.set()
                    return original(*args, **kwargs)
                with patch.object(pending, 'result', side_effect=join):
                    with self.assertRaisesRegex(ValueError, '状态已变化'):
                        self.reads.read_monitor('/positions', blocked, self.token)
                with self.assertRaisesRegex(ValueError, '状态已变化'):
                    first.result()
                read.assert_called_once()
                self.assertEqual(self.reads.read_monitor('/positions', read, self.token)[0], {'positions': []})
                self.assertEqual(read.call_count, 2)
            finally:
                release.set()

    def test_network_failure_backoff_is_shared_by_symbols_and_revisions_only_for_failed_path(self):
        read = Mock(side_effect=httpx.ConnectTimeout('private address'))
        with patch('src.arcus.execution.time.monotonic', return_value=10):
            for monitor in (True, False, True):
                self.revision += 1
                with self.assertRaises(httpx.ConnectTimeout):
                    method = self.reads.read_monitor if monitor else self.reads.read
                    method('/positions', read, self.token)
            read.assert_called_once()
            self.assertEqual(self.reads.read('/account', lambda: {'free': 12}, self.token), {'free': 12})

    def test_late_failed_old_epoch_cannot_poison_new_success(self):
        entered, release = threading.Event(), threading.Event()
        def old():
            entered.set()
            self.assertTrue(release.wait(2))
            raise httpx.ConnectTimeout('old request')
        with ThreadPoolExecutor(1) as pool:
            try:
                pending = pool.submit(self.reads.read, '/positions', old, self.token)
                self.assertTrue(entered.wait(1))
                self.reads.invalidate()
                self.reads.read_monitor('/positions', lambda: {'size': 1}, self.token)
            finally:
                release.set()
            with self.assertRaises(httpx.ConnectTimeout):
                pending.result()
        fresh = Mock()
        self.assertEqual(self.reads.read_monitor('/positions', fresh, self.token)[0], {'size': 1})
        fresh.assert_not_called()

    def test_completed_reads_are_never_reused_by_later_prechecks(self):
        read = Mock(side_effect=[{'size': 1}, {'size': 2}])
        self.assertEqual(self.reads.read('/positions', read, self.token)['size'], 1)
        self.assertEqual(self.reads.read('/positions', read, self.token)['size'], 2)
        self.assertEqual(read.call_count, 2)

    def test_different_endpoints_remain_parallel(self):
        entered, release = threading.Event(), threading.Event()
        def positions():
            entered.set()
            release.wait(2)
            return {}
        with ThreadPoolExecutor(1) as pool:
            try:
                pending = pool.submit(self.reads.read, '/positions', positions, self.token)
                self.assertTrue(entered.wait(1))
                self.assertEqual(self.reads.read('/account', lambda: {'free': 12}, self.token), {'free': 12})
            finally:
                release.set()
            pending.result()

    def test_notification_during_read_discards_the_old_evidence(self):
        def read():
            self.revision += 1
            return {'positions': []}
        with self.assertRaisesRegex(ValueError, '状态已变化'):
            self.reads.read('/positions', read, self.token)

    def test_submission_boundary_cannot_join_an_old_inflight_read(self):
        entered, release = threading.Event(), threading.Event()
        def old():
            entered.set()
            release.wait(2)
            return {'size': 0}
        with ThreadPoolExecutor(1) as pool:
            try:
                pending = pool.submit(self.reads.read, '/positions', old, self.token)
                self.assertTrue(entered.wait(1))
                self.reads.invalidate()
                self.assertEqual(self.reads.read('/positions', lambda: {'size': 1}, self.token), {'size': 1})
            finally:
                release.set()
            with self.assertRaisesRegex(ValueError, '状态已变化'):
                pending.result()

    def test_client_uses_coalescer_only_for_account_and_positions(self):
        client = object.__new__(ArcusClient)
        client.wallet_address, client.account_index = 'test', 0
        client.ws = _ArcusWebSocket('unused', None, 'test', 0)
        client._account_reads = Mock()
        client._account_reads.read.return_value = {'data': {'positions': []}}
        client._get = Mock(return_value={'orders': []})
        self.assertEqual(client.positions(), {'positions': []})
        client.account()
        self.assertEqual([call.args[0] for call in client._account_reads.read.call_args_list],
                         ['/v1/positions', '/v1/account'])
        client.orders()
        client._get.assert_called_once_with('/v1/orders', {'address': 'test', 'accountIndex': 0})
        client._account_changed()
        client._account_reads.invalidate.assert_called_once()

    def test_submit_and_cancel_invalidate_even_when_transport_fails(self):
        client = object.__new__(ArcusClient)
        client.wallet_address, client.account_index = 'test', 0
        client.signing_key, client.api_key, client.order_timeout = None, 'test', 1
        client._account_reads = self.reads
        client.market = Mock(return_value={'market_id': 1, 'tick_size': '.01', 'step_size': '.01'})
        observed_epochs = []
        def fail(*args, **kwargs):
            observed_epochs.append(self.reads.epoch)
            raise RuntimeError('transport unavailable')
        client.ws = SimpleNamespace(rpc=fail)
        with patch('src.arcus.execution.build_order_payload', return_value=('typed', {}, 1)), \
                patch('src.arcus.execution.build_cancel_payload', return_value=('typed', {}, 1)):
            with self.assertRaises(RuntimeError):
                client.submit('GME', 'buy', 1, 10, 'test')
            self.assertEqual(self.reads.epoch, 2)
            with self.assertRaises(RuntimeError):
                client.cancel('GME', 'order-1')
            self.assertEqual(self.reads.epoch, 4)
        self.assertEqual(observed_epochs, [1, 3])


class AccountNotificationTests(unittest.TestCase):
    def setUp(self):
        self.ws = _ArcusWebSocket('unused', None, 'test', 0)

    def test_identical_position_snapshot_does_not_discard_a_running_read(self):
        message = {'channel': 'positions', 'contents': {'positions': [
            {'symbol': 'GME', 'positionSize': '1', 'markPx': '25'}]}}
        self.ws._handle(message)
        reads = _AccountReadFlights()
        revision = lambda: self.ws.account_revision
        def read():
            self.ws._handle(message)
            return {'positions': [{'symbol': 'GME', 'positionSize': '1'}]}
        self.assertEqual(reads.read('/positions', read, revision)['positions'][0]['positionSize'], '1')
        self.assertEqual(self.ws.account_revision, 1)
        message['contents']['positions'][0]['positionSize'] = '0'
        self.ws._handle(message)
        self.assertEqual(self.ws.account_revision, 2)

    def test_changed_valuation_or_balance_still_invalidates_entry_evidence(self):
        for contents in ({'freeCollateral': '10', 'equity': '12'},
                         {'equity': '12', 'freeCollateral': '10'},
                         {'freeCollateral': '9', 'equity': '12'},
                         {'freeCollateral': '9', 'equity': '13'}):
            self.ws._handle({'channel': 'account', 'contents': contents})
        self.assertEqual(self.ws.account_revision, 3)

    def test_identical_fills_orders_and_unknown_delta_messages_always_invalidate(self):
        for channel, contents in (
                ('userFills', [{'orderId': 'one', 'size': 1, 'price': 25}]),
                ('orders', {'orders': [{'orderId': 'one', 'status': 'FILLED'}]}),
                ('positions', {'delta': {'GME': 1}}),
                ('positions', {'positions': [{'symbol': 'GME', 'sizeDelta': 1}]}),
                ('account', {'balanceDelta': 1}),
                ('positions', {})):
            before = self.ws.account_revision
            positions_before = self.ws.positions_revision
            for _ in range(2):
                self.ws._handle({'channel': channel, 'contents': contents})
            self.assertEqual(self.ws.account_revision, before+2, channel)
            self.assertEqual(self.ws.positions_revision, positions_before+2, channel)


class PassivePositionRevisionTests(unittest.TestCase):
    def setUp(self):
        self.client = object.__new__(ArcusClient)
        self.client.wallet_address, self.client.account_index = 'test', 0
        self.ws = self.client.ws = _ArcusWebSocket('unused', None, 'test', 0)
        self.client._account_reads = _AccountReadFlights()
        self.ws._ready.set()
        self.position(size='1', mark='25')
        self.account(free='10')

    def position(self, size='1', mark='25', **extra):
        self.ws._handle({'channel': 'positions', 'contents': {'positions': [
            {'symbol': 'GME', 'positionSize': size, 'markPx': mark,
             'positionValueNotional': str(float(size)*float(mark)), **extra}]}})

    def account(self, free='10', **extra):
        self.ws._handle({'channel': 'account', 'contents': {
            'freeCollateral': free, 'equity': free, **extra}})

    def test_valuation_updates_during_monitor_read_keep_quantity_evidence(self):
        def read(*args):
            self.position(mark='26', unrealizedPnl='1')
            # The first appearance of a valuation field is also harmless.
            self.account(free='11')
            return {'positions': [{'symbol': 'GME', 'positionSize': '1'}]}
        self.client._get = Mock(side_effect=read)
        payload, observed = self.client.monitor_positions()
        self.assertEqual(payload['positions'][0]['positionSize'], '1')
        self.assertTrue(observed)
        again = self.client.monitor_positions()
        self.assertEqual(again, (payload, observed))
        self.client._get.assert_called_once()

    def test_same_updates_still_reject_foreground_entry_evidence(self):
        for update in (lambda: self.position(mark='26'), lambda: self.account(free='11')):
            with self.subTest(update=update):
                def read(*args):
                    update()
                    return {'positions': []}
                self.client._get = Mock(side_effect=read)
                with self.assertRaisesRegex(ValueError, '状态已变化'):
                    self.client.positions()

    def test_nested_account_positions_valuation_does_not_invalidate_passive_read(self):
        import copy
        for wrapped in (False, True):
            for mapping in (False, True):
                self.setUp()
                row = dict(marketId=7, marketDisplayName='GME-USD', size='1', side='long',
                    averageEntryPrice='25', cumulativeFunding='0', leverage='3', marginMode='cross',
                    borrowedCapital='0', marginUsed='8', markPx='25', unrealizedPnl='0',
                    positionValueNotional='25', sequenceNumber=1)
                account = dict(freeCollateral='10', accountEquity='30', lastSequenceId=1,
                    positions={'7': row} if mapping else [row])
                def publish(value):
                    self.ws._handle(dict(channel='account', contents=dict(account=value) if wrapped else value))
                publish(account)
                changed = copy.deepcopy(account)
                changed.update(freeCollateral='11', accountEquity='31')
                updated = changed['positions']['7'] if mapping else changed['positions'][0]
                updated.update(markPx='26', unrealizedPnl='1', positionValueNotional='26', marginUsed='8.5')
                def read(*args):
                    publish(changed)
                    return dict(positions=[dict(symbol='GME', size='1')])
                self.client._get = Mock(side_effect=read)
                before = self.ws.account_read_revision()
                self.assertEqual(self.client.monitor_positions()[0]['positions'][0]['size'], '1')
                after = self.ws.account_read_revision()
                self.assertGreater(after[1], before[1])  # entry evidence remains strict
                self.assertEqual(after[2], before[2])

    def test_nested_account_real_position_or_unknown_field_change_still_invalidates(self):
        for field, value in (('size','2'), ('side','short'), ('averageEntryPrice','26'),
                             ('leverage','4'), ('marginMode','isolated'), ('cumulativeFunding','1'),
                             ('borrowedCapital','1'), ('liquidated',True), ('unknownRisk',1)):
            with self.subTest(field=field):
                self.setUp()
                row = dict(symbol='GME', size='1', side='long', averageEntryPrice='25')
                self.account(positions=[row], accountEquity='20')
                def read(*args):
                    self.account(positions=[dict(row, **{field:value})], accountEquity='20')
                    return dict(positions=[])
                self.client._get = Mock(side_effect=read)
                with self.assertRaisesRegex(ValueError, '状态已变化'):
                    self.client.monitor_positions()

    def test_actual_mutations_reject_monitor_read(self):
        updates = [lambda: self.position(size='0'), lambda: self.position(size='-1'),
                   lambda: self.position(side='short'), lambda: self.position(entryPrice='26'),
                   lambda: self.position(liquidated=True), lambda: self.account(positions=[]),
                   lambda: self.ws._handle({'channel': 'positions', 'contents': {'positions': []}}),
                   lambda: self.ws._handle({'channel': 'positions', 'contents': {'delta': 1}}),
                   lambda: self.ws._handle({'channel': 'userFills', 'contents': []}),
                   lambda: self.ws._handle({'channel': 'orders', 'contents': []}),
                   lambda: self.client._account_changed()]
        for update in updates:
            with self.subTest(update=update):
                self.setUp()
                def read(*args):
                    update()
                    return {'positions': []}
                self.client._get = Mock(side_effect=read)
                with self.assertRaisesRegex(ValueError, '状态已变化'):
                    self.client.monitor_positions()

    def test_row_order_and_timestamps_do_not_change_position_revision(self):
        rows = [{'symbol': 'GME', 'size': 1}, {'symbol': 'WLFI', 'size': -2}]
        self.ws._handle({'channel': 'positions', 'contents': {'positions': rows, 'timestamp': 1}})
        before = self.ws.positions_revision
        self.ws._handle({'channel': 'positions', 'contents': {'positions': rows[::-1], 'timestamp': 2}})
        self.assertEqual(self.ws.positions_revision, before)
        rows[0]['symbol'] = 'SNDK'
        self.ws._handle({'channel': 'positions', 'contents': {'positions': rows}})
        self.assertEqual(self.ws.positions_revision, before+1)

    def test_disconnect_invalidates_both_revisions(self):
        before = self.ws.account_read_revision()
        with patch('websockets.sync.client.connect', side_effect=RuntimeError('offline')):
            self.ws._run()
        after = self.ws.account_read_revision()
        self.assertEqual(after, (False, before[1]+1, before[2]+1))

    def test_mixed_mode_flights_share_get_but_validate_their_own_evidence(self):
        for owner_monitor in (False, True):
            for mutation in ('valuation', 'quantity'):
                with self.subTest(owner_monitor=owner_monitor, mutation=mutation):
                    self.setUp()
                    entered, release, joined = threading.Event(), threading.Event(), threading.Event()
                    class ObservedFuture(Future):
                        def result(self, *args, **kwargs):
                            if not self.done():
                                joined.set()
                            return super().result(*args, **kwargs)
                    def read(*args):
                        entered.set()
                        if not release.wait(2):
                            raise AssertionError('test did not release request')
                        return {'positions': [{'symbol': 'GME', 'size': 1}]}
                    self.client._get = Mock(side_effect=read)
                    monitor, strict = self.client.monitor_positions, self.client.positions
                    owner, waiter = (monitor, strict) if owner_monitor else (strict, monitor)
                    with patch('src.arcus.execution.Future', ObservedFuture), ThreadPoolExecutor(2) as pool:
                        try:
                            first = pool.submit(owner)
                            self.assertTrue(entered.wait(1))
                            self.position(mark='26') if mutation == 'valuation' else self.position(size='2')
                            second = pool.submit(waiter)
                            self.assertTrue(joined.wait(1))
                        finally:
                            release.set()
                        passive, foreground = (first, second) if owner_monitor else (second, first)
                        with self.assertRaisesRegex(ValueError, '状态已变化'):
                            foreground.result()
                        if mutation == 'valuation':
                            self.assertEqual(passive.result()[0]['positions'][0]['size'], 1)
                        else:
                            with self.assertRaisesRegex(ValueError, '状态已变化'):
                                passive.result()
                    self.client._get.assert_called_once()


if __name__ == '__main__':
    unittest.main()
