"""Slow local history I/O must not stop API heartbeats or quote delivery."""
import asyncio
import importlib
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from src.api_v2.models import Opportunity


class ApiReadResponsivenessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.module = importlib.import_module('src.api_v2.app')

    def row(self, symbol):
        return Opportunity(canonical_symbol=symbol, buy_venue='alpha', sell_venue='beta',
                           buy_price=100, sell_price=101, gross_bps=100)

    async def check_responsive(self, operation, started, release, finished):
        task = asyncio.create_task(operation())
        try:
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            # If I/O runs on the event loop, its bounded fixture wait will
            # finish before this coroutine can resume.
            self.assertFalse(finished.is_set(), 'history I/O blocked the API event loop')
            health = await asyncio.wait_for(self.module.health(), .5)
            self.assertEqual(health['mode'], 'readonly')
            self.assertFalse(task.done())
        finally:
            release.set()
            await asyncio.wait_for(task, 2)
        return task.result()

    def slow(self, value=None):
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        def work(*args, **kwargs):
            started.set()
            release.wait(1)
            finished.set()
            return value if value is not None else args[0]
        return Mock(side_effect=work), (started, release, finished)

    async def test_single_market_history_write_does_not_block_health(self):
        module = self.module
        row = self.row('FAST-PERP')
        write, events = self.slow()
        adapters = {name: SimpleNamespace(venue=name, get_quote=AsyncMock(return_value=None))
                    for name in ('alpha', 'beta')}
        with patch.object(module.state, 'adapters', adapters), \
             patch.object(module.state, 'quote_slots', asyncio.Semaphore(2)), \
             patch.object(module.state, 'history', SimpleNamespace(append=write)), \
             patch.object(module, 'build_opportunities', return_value=[row]):
            result = await self.check_responsive(lambda: module.calculate_opportunities(
                'FAST', [('alpha', 'beta')]), *events)
        self.assertEqual(result, [row])
        write.assert_called_once_with('FAST-PERP', [row])

    async def run_batch(self, write, enrich, events):
        module = self.module
        async def calculate(symbol, *args, **kwargs):
            self.assertIs(kwargs.get('record'), False)
            return [self.row(module.canonical_perpetual(symbol))]
        with patch.object(module.state, 'adapters', {'alpha': None, 'beta': None}), \
             patch.object(module.state, 'history', SimpleNamespace(append_many=write)), \
             patch.object(module, 'calculate_opportunities', side_effect=calculate), \
             patch.object(module, 'attach_history_stats', enrich):
            return await self.check_responsive(lambda: module.opportunities(
                symbol=None, symbols='FAST,SLOW', venues='alpha,beta', venues_pair=None,
                notional=12, gross_min_bps=101, gross_max_bps=0,
                target_mode='center', target_window_seconds=604800,
                history_window_seconds=86400), *events)

    async def test_http_batch_records_all_markets_once_without_blocking_health(self):
        write, events = self.slow()
        result = await self.run_batch(write, lambda rows, *args: rows, events)
        self.assertEqual(result, [])  # Display filter must not remove observations.
        self.assertEqual(write.call_count, 1)
        self.assertEqual({row.canonical_symbol for row in write.call_args.args[0]},
                         {'FAST-PERP', 'SLOW-PERP'})

    async def test_history_enrichment_does_not_block_health(self):
        enrich, events = self.slow()
        await self.run_batch(Mock(), enrich, events)
