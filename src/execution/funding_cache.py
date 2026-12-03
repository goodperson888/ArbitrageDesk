"""Pure funding-window bookkeeping; no quote or trading I/O."""
from datetime import datetime, timedelta
from decimal import Decimal
import math


FUNDING_REFRESH = 30.
FUNDING_MAX_AGE = 90.
FUNDING_RETRY = 15.
FUNDING_FULL_REFRESH = 600.
FUNDING_OVERLAP = 120.


def row_time(row, venue):
    value = row.get('time') if venue == 'arcus' else row.get('timestamp')
    if isinstance(value, bool) or value is None:
        raise ValueError('资金费流水时间缺失')
    if venue == 'arcus':
        result = float(value) / 1_000_000
    elif isinstance(value, (float, int)) or str(value).isdigit():
        result = float(value) / 1000 if float(value) > 1e11 else float(value)
    else:
        result = datetime.fromisoformat(str(value).replace('Z', '+00:00')).timestamp()
    if not math.isfinite(result):
        raise ValueError('资金费流水时间无效')
    return result


def row_total(rows, venue):
    total = Decimal(0)
    for row in rows:
        amount = Decimal(str(row['payment' if venue == 'arcus' else 'change']))
        if not amount.is_finite():
            raise ValueError('资金费流水金额无效')
        total += amount
    return float(total)


def incremental_start(previous, opened, now, observed):
    """Only explicitly validated ledgers may shorten the query window."""
    if not previous or observed-previous['full_at'] >= FUNDING_FULL_REFRESH:
        return opened
    return max(opened, previous['end']-timedelta(seconds=FUNDING_OVERLAP))


def merge_window(previous, settlement, opened, start, end, observed, venue):
    """Replace the overlap as a whole; preserve equal legitimate payments.

    Replacing rather than ID-deduplicating handles corrections/deletions and
    venues which do not expose unique row IDs. A periodic full read also
    catches postings older than the overlap. Invalid rows never become a
    complete incremental ledger.
    """
    rows = settlement.get('rows')
    if not isinstance(rows, list):
        if start != opened:
            raise ValueError('增量资金费缺少完整流水')
        return settlement, None
    if any(not start.timestamp() <= row_time(r, venue) <= end.timestamp() for r in rows):
        raise ValueError('资金费流水超出查询范围')
    total = row_total(rows, venue)
    if not math.isclose(total, float(settlement['funding_usdc']), abs_tol=1e-10, rel_tol=1e-10):
        raise ValueError('资金费流水与合计不符')
    full = start == opened
    if not full:
        if not previous:
            raise ValueError('增量资金费缺少原始流水')
        rows = [r for r in previous['settlement']['rows'] if row_time(r, venue) < start.timestamp()] + rows
    value = dict(settlement, rows=rows, funding_usdc=row_total(rows, venue))
    return value, dict(settlement=value, end=end,
                      full_at=observed if full else previous['full_at'])


def funding_entry(trader, position, leg):
    key = (id(trader), position.symbol, position.open_time.isoformat())
    generation = (getattr(position, leg+'_size', None), getattr(position, leg+'_side', None))
    return key, trader, position.symbol, position.open_time, generation


def usable_funding(cached, now):
    if not cached or not 0 <= now-cached[2] <= FUNDING_MAX_AGE:
        return False
    value = cached[1]
    return (isinstance(value, dict) and
            now < value.get('_valid_until', cached[2]+FUNDING_MAX_AGE))
