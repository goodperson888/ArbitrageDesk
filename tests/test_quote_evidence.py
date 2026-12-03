"""Entry evidence preserves quote age/version without requests or raw data."""
from datetime import datetime, timezone, timedelta
import json
import unittest
from unittest.mock import patch

from src.execution.quote_evidence import paired_quote_evidence


class QuoteEvidenceTests(unittest.TestCase):
    def test_original_clocks_and_versions_preserve_skew_and_no_private_payload(self):
        now = datetime(2026, 12, 2, tzinfo=timezone.utc)
        a = dict(bid=100, ask=101, updated_at=(now-timedelta(milliseconds=600)).isoformat(),
                 received_at=(now-timedelta(milliseconds=400)).isoformat(),
                 exchange_at='2026-12-01T23:59:59.600000+00:00', offset=8, nonce=23,
                 source='lighter_websocket', private_key='must-not-copy', raw={'secret': 'hidden'})
        b = dict(bid=102, ask=103, updated_at=(now-timedelta(milliseconds=100)).isoformat(),
                 received_at=(now-timedelta(milliseconds=50)).isoformat(), offset=9, nonce=35)
        with patch('src.execution.quote_evidence.datetime', wraps=datetime) as clock:
            clock.now.return_value = now
            result = paired_quote_evidence(a, b, ('lighter', 'lighter_rh'))
        self.assertEqual(result['first']['age_ms'], 600)
        self.assertEqual(result['second']['received_age_ms'], 50)
        self.assertEqual((result['updated_skew_ms'], result['received_skew_ms']), (500, 350))
        self.assertEqual(result['first']['nonce'], 23)
        self.assertEqual(result['first']['updated_at'], a['updated_at'])
        self.assertNotIn('private_key', json.dumps(result))
        self.assertNotIn('hidden', json.dumps(result))

    def test_unknown_clocks_remain_unknown_and_non_finite_data_is_not_serialized(self):
        result = paired_quote_evidence(dict(bid=float('nan'), updated_at='bad', received_at='2026-12-01'),
                                       dict(ask=102), ('lighter', 'arcus'))
        self.assertIsNone(result['first']['age_ms'])
        self.assertIsNone(result['first']['received_age_ms'])
        self.assertIsNone(result['updated_skew_ms'])
        json.dumps(result, allow_nan=False)

    def test_arcus_exchange_clock_and_signed_future_age_are_diagnostic_only(self):
        now = datetime(2026, 12, 2, tzinfo=timezone.utc)
        q = dict(updated_at=(now+timedelta(milliseconds=100)).isoformat(),
                 exchange_updated_at='2026-12-02T00:00:00.123456789Z')
        with patch('src.execution.quote_evidence.datetime', wraps=datetime) as clock:
            clock.now.return_value = now
            result = paired_quote_evidence(q, {}, ('arcus', 'lighter'))
        self.assertEqual(result['first']['age_ms'], -100)
        self.assertEqual(result['first']['exchange_updated_at'], q['exchange_updated_at'])

    def test_sizing_book_metadata_is_kept_without_copying_depth_or_replacing_sized_prices(self):
        q = dict(bid=100, ask=101, updated_at='2026-12-02T00:00:00Z',
                 sizing_book=dict(source='arcus_rest_depth', received_at='2026-12-02T00:00:01Z',
                                  nonce=43, bid=999, asks=[{'price': 999}], secret='hidden'))
        evidence = paired_quote_evidence(q, {}, ('arcus', 'lighter'))['first']
        self.assertEqual(evidence['source'], 'arcus_rest_depth')
        self.assertEqual(evidence['nonce'], 43)
        self.assertEqual(evidence['bid'], 100)
        self.assertEqual(evidence['received_at'], q['sizing_book']['received_at'])
        self.assertNotIn('secret', evidence)
        self.assertNotIn('asks', evidence)


if __name__ == '__main__':
    unittest.main()
