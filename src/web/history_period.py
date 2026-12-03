"""Local history filters and accounting summaries; never read exchange APIs."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from src.web.execution_book import number

BEIJING = timezone(timedelta(hours=8))
LEGS = ('variational', 'lighter')


def local_time(value):
    try:
        stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return stamp.replace(tzinfo=BEIJING) if stamp.tzinfo is None else stamp.astimezone(BEIJING)
    except (TypeError, ValueError, AttributeError):
        return None


def period_selection(args, now=None):
    mode = args.get('date_range', 'all')
    today = (now or datetime.now(BEIJING)).astimezone(BEIJING).date()
    if mode not in ('all', 'today', '7d', '30d', 'custom'):
        raise ValueError('请选择有效的历史日期范围')
    start = end = None
    if mode == 'custom':
        try:
            start, end = (date.fromisoformat(args.get(key, '')) for key in ('start_date', 'end_date'))
        except (TypeError, ValueError):
            raise ValueError('请选择完整有效的开始和结束日期') from None
        if start > end:
            raise ValueError('开始日期不能晚于结束日期')
        if end == date.max:
            raise ValueError('结束日期超出支持范围')
    elif mode != 'all':
        end = today
        start = today - timedelta(days={'today': 0, '7d': 6, '30d': 29}[mode])
    return {'mode': mode, 'start_date': start.isoformat() if start else None,
            'end_date': end.isoformat() if end else None, 'timezone': 'Asia/Shanghai',
            'date_basis': 'closed_time', 'open_positions_scope': 'all'}


def in_period(value, period):
    if period['mode'] == 'all':
        return True
    stamp = local_time(value)
    return bool(stamp and period['start_date'] <= stamp.date().isoformat() <= period['end_date'])


def _sum(values):
    return float(sum((Decimal(str(value)) for value in values), Decimal(0)))


def _amount(value):
    try:
        parsed = float(Decimal(str(value)))
        return parsed if number(parsed) and not isinstance(value, bool) else None
    except (InvalidOperation, ValueError, TypeError, OverflowError):
        return None


def _leg_breakdown(row, leg):
    size = row.get('entry_size_' + leg)
    if not number(size) or size <= 0:
        return None
    venue = row.get(leg + '_venue') or leg
    accounting = (row.get('accounting_legs') or {}).get(leg) or {}
    gross, fees, funding = (accounting.get(key) for key in
                           ('gross_price_pnl_usdc', 'fees_usdc', 'funding_usdc'))
    if not number(gross):
        entry, close = row.get('entry_price_' + leg), row.get('close_price_' + leg)
        if (row.get(leg + '_side') in ('buy', 'long', 'sell', 'short') and
                all(number(value) and value > 0 for value in (entry, close))):
            sign = 1 if row.get(leg + '_side') in ('long', 'buy') else -1
            gross = _sum([float((Decimal(str(close)) - Decimal(str(entry))) * Decimal(str(size)) * sign)])
    estimated = False
    if not number(fees) and number(row.get('provisional_pnl_usdc')):
        components = ((row.get('recovered_close_fills') or {}).get(leg) or {}).get('fee_components') or []
        estimates = {str(item['order_id']): item['fees_usdc'] for item in row.get('fee_estimates', [])
                     if item.get('venue') == venue and number(item.get('fees_usdc'))}
        values = [_amount(item.get('fees_usdc')) if _amount(item.get('fees_usdc')) is not None
                  else estimates.get(str(item.get('order_id'))) for item in components]
        if values and all(number(value) for value in values):
            fees, estimated = _sum(values), True
    settlement = (row.get('funding_settlements') or {}).get(leg) or {}
    if (not number(funding) and settlement.get('complete') is True and
            (not row.get('grid_cycle_id') or settlement.get('allocation') in
             ('layer_quantity_at_settlement', 'order_receipt'))):
        funding = settlement.get('funding_usdc')
    values = [gross, fees, funding]
    return {'venue': venue, 'leg': leg,
            'gross_price_pnl_usdc': gross if number(gross) else None,
            'fees_usdc': fees if number(fees) else None,
            'funding_usdc': funding if number(funding) else None,
            'net_pnl_usdc': _sum([gross, -fees, funding]) if all(number(v) for v in values) else None,
            'provisional': estimated}


def apply_period(book, period, history_errors=False):
    """Filter the whole book before UI pagination; keep live exposure visible.

    Only whole, calculable orders enter the period net. Pending subtotals are
    not profits. Per-venue attribution must reconcile to the same order net;
    legacy totals without a split stay explicitly unallocated.
    """
    all_closed = book.get('closed_positions', [])
    selected = [row for row in all_closed if in_period(row.get('closed_time'), period)]
    venues, nets, final_nets = {}, [], []
    pending = provisional = unallocated_count = 0
    unallocated = []
    for row in selected:
        parts = [part for leg in LEGS if (part := _leg_breakdown(row, leg)) is not None]
        row['pnl_by_venue'] = parts
        row['pnl_by_venue_reconciled'] = None
        final = row.get('realized_pnl_usdc')
        net = final if number(final) else row.get('provisional_pnl_usdc')
        if not number(net):
            pending += 1
            continue
        nets.append(net)
        if number(final):
            final_nets.append(final)
        else:
            provisional += 1
        reconciled = bool(parts and all(number(part['net_pnl_usdc']) for part in parts) and
                          abs(_sum(part['net_pnl_usdc'] for part in parts) - net) <= 0.00000001)
        row['pnl_by_venue_reconciled'] = reconciled
        if not reconciled:
            unallocated.append(net)
            unallocated_count += 1
        for part in parts:
            stats = venues.setdefault(part['venue'], {'venue': part['venue'], 'order_count': 0,
                'provisional_count': 0, **{key: [] for key in
                ('gross_price_pnl_usdc', 'fees_usdc', 'funding_usdc', 'net_pnl_usdc')}})
            stats['order_count'] += 1
            stats['provisional_count'] += int(part['provisional'])
            for key in ('gross_price_pnl_usdc', 'fees_usdc', 'funding_usdc', 'net_pnl_usdc'):
                stats[key].append(part[key] if key != 'net_pnl_usdc' or reconciled else None)
    breakdown = []
    for stats in venues.values():
        for key in ('gross_price_pnl_usdc', 'fees_usdc', 'funding_usdc', 'net_pnl_usdc'):
            values = stats[key]
            known = [value for value in values if number(value)]
            stats['known_' + key] = _sum(known) if known else None
            stats[key] = _sum(values) if all(number(value) for value in values) else None
        breakdown.append(stats)
    opened = book.get('open_positions', [])
    float_values = [row.get('unrealized_pnl_usdc') for row in opened]
    complete = not pending and not history_errors
    known_available = bool(nets) or (not selected and not history_errors)
    book['closed_positions'] = selected
    book['other_fills'] = [row for row in book.get('other_fills', []) if in_period(row.get('timestamp'), period)]
    if period['mode'] != 'all':
        book['grid_cycles'] = []  # Lifetime grid totals do not describe a selected period.
    book['period'] = {**period, 'undated_closed_count': sum(not local_time(row.get('closed_time')) for row in all_closed)}
    book['period_summary'] = {
        'closed_count': len(selected), 'open_count': len(opened),
        'paired_closed_count': sum(row.get('hedge_status') == 'paired' for row in selected),
        'single_leg_recovered_count': sum(row.get('hedge_status') == 'single_leg_recovered' for row in selected),
        'net_pnl_usdc': _sum(nets) if complete else None,
        'known_net_pnl_usdc': _sum(nets) if known_available else None,
        'verified_net_pnl_usdc': _sum(final_nets), 'calculated_count': len(nets),
        'pending_count': pending, 'provisional_count': provisional, 'complete': complete,
        'total_profit_usdc': _sum(value for value in nets if value > 0) if known_available else None,
        'total_loss_usdc': _sum(value for value in nets if value < 0) if known_available else None,
        'unrealized_pnl_usdc': _sum(float_values) if all(number(v) for v in float_values) else None,
        'by_venue': sorted(breakdown, key=lambda row: row['venue']),
        'unallocated_net_pnl_usdc': _sum(unallocated), 'unallocated_count': unallocated_count,
        'history_incomplete': bool(history_errors)}
