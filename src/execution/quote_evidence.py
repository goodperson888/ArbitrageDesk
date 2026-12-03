"""Bounded quote facts for existing entry events; no I/O or admission rules."""
from datetime import datetime, timezone
import re

from src.execution.close_diagnostics import quote_snapshot


def _stamp(value):
    if not isinstance(value, str):
        return None
    try:
        value = re.sub(r'(\.\d{6})\d+', r'\1', value)
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return parsed if parsed.tzinfo is not None else None
    except ValueError:
        return None


def paired_quote_evidence(first, second, venues):
    """Keep original clocks/versions, never make an old quote look new."""
    try:
        now = datetime.now(timezone.utc)
        legs = {}
        for name, quote, venue in zip(('first', 'second'), (first, second), venues):
            book = quote.get('sizing_book')
            leg = quote_snapshot(book) if isinstance(book, dict) else {}
            leg.update(quote_snapshot(quote))
            leg['venue'] = str(venue)[:48]
            for field, age in (('updated_at', 'age_ms'), ('received_at', 'received_age_ms')):
                stamp = _stamp(leg.get(field))
                leg[age] = round((now - stamp).total_seconds() * 1000, 3) if stamp else None
            legs[name] = leg
        result = dict(observed_at=now.isoformat(), **legs)
        for field, key in (('updated_at', 'updated_skew_ms'), ('received_at', 'received_skew_ms')):
            a, b = (_stamp(legs[name].get(field)) for name in ('first', 'second'))
            result[key] = round(abs((a - b).total_seconds()) * 1000, 3) if a and b else None
        return result
    except (TypeError, ValueError, OverflowError, AttributeError):
        # Optional evidence must not change a trade decision.
        return {}
