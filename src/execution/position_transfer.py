"""Portable trading records. Import never submits, cancels or replays an order."""
import copy
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from src.execution.orders import decimal
from itertools import permutations

VENUES = ('variational', 'lighter', 'lighter_rh', 'standx', 'arcus')
RECOVERABLE = {'lighter', 'lighter_rh', 'arcus'}
STATE_SCOPES = {'data/hedge_state.json': []}
STATE_SCOPES.update({f"data/hedge_state_{'_'.join(scope)}.json": list(scope)
                     for size in range(2, len(VENUES) + 1) for scope in permutations(VENUES, size)})
JOURNAL_FIELDS = {'venue', 'account', 'client_id', 'intent', 'state', 'result'}


class TransferError(ValueError):
    """A bounded explanation that never contains a parser or SDK response."""


def account_bindings(files, venues):
    env = files['.env']
    config = files['config/config.yaml']
    result = {}
    for venue in venues:
        if venue == 'arcus':
            result[venue] = {'wallet': str(env.get('ARCUS_WALLET_ADDRESS', '')).lower(),
                'index': str(env.get('ARCUS_ACCOUNT_INDEX', '')),
                'url': (config.get('arcus') or {}).get('api', {}).get('base_url', 'https://api.arcus.xyz')}
            if not result[venue]['wallet'] or not result[venue]['index']:
                raise TransferError('原持仓账户信息不完整，请先检查平台配置')
        else:
            prefix = 'LIGHTER_RH_' if venue == 'lighter_rh' else 'LIGHTER_'
            result[venue] = {'index': str(env.get(prefix + 'ACCOUNT_INDEX', ''))}
            if not result[venue]['index']:
                raise TransferError('原持仓账户信息不完整，请先检查平台配置')
    return result


def normalize(records, files):
    if (not isinstance(records, dict) or set(records) - {'states', 'journal', 'events', 'platform_history', 'time_basis'} or
            not {'states', 'journal', 'events', 'platform_history'} <= set(records) or
            records.get('time_basis', 'legacy_local') not in ('legacy_local', 'utc') or
            not isinstance(records['states'], dict) or not isinstance(records['journal'], list) or
            not set(records['states']) <= STATE_SCOPES.keys()):
        raise TransferError('持仓备份格式无效')
    result = copy.deepcopy(records)
    active_files, ids = [], set()
    for name, state in result['states'].items():
        if not isinstance(state, dict) or not isinstance(state.get('positions'), list):
            raise TransferError('持仓记录格式无效')
        for key, default in (('daily_trades', 0), ('daily_pnl', 0),
                             ('day', datetime.now().date().isoformat()), ('last_trade_time', None)):
            state.setdefault(key, default)
        local_ids = set()
        for row in state['positions']:
            if not isinstance(row, dict) or not isinstance(row.get('id'), str) or not row['id']:
                raise TransferError('持仓编号缺失，无法迁移')
            if row['id'] in local_ids:
                raise TransferError('持仓编号重复，需先核对原记录')
            local_ids.add(row['id'])
            for field in ('symbol', 'variational_side', 'lighter_side', 'open_time', 'status'):
                if not isinstance(row.get(field), str) or not row[field]:
                    raise TransferError('订单必要信息缺失，无法迁移')
            for field in ('open_time', 'closed_time', 'close_started_time'):
                if row.get(field) is not None:
                    datetime.fromisoformat(row[field])
            for field in ('variational_size', 'lighter_size', 'entry_price_variational', 'entry_price_lighter'):
                if decimal(row.get(field)) < 0:
                    raise TransferError('订单数量或成交价格无效')
            if row.get('status') != 'closed':
                if row['id'] in ids:
                    raise TransferError('多份记录包含同一未平仓订单，请先核对原记录')
                ids.add(row['id'])
        active = [row for row in state['positions'] if row.get('status') != 'closed']
        # Never migrate a machine's short-lived permission or cached marks.
        state.pop('resume_proof', None)
        state.pop('resume_verified_at', None)
        state['resume_verified'] = False
        if not active:
            state.pop('migration_accounts', None)
            continue
        scope = STATE_SCOPES[name]
        managed = (state.get('runtime_scope') or {}).get('managed_venues', scope)
        if (len(scope) < 2 or not set(scope) <= RECOVERABLE or not isinstance(managed, list) or
                not set(scope) <= set(managed) or not set(managed) <= RECOVERABLE):
            raise TransferError('该未平仓平台暂不支持换机接管；可选择仅导出配置')
        for row in active:
            pair = [row.get('variational_venue'), row.get('lighter_venue')]
            if len(set(pair)) != 2 or not set(pair) <= set(managed):
                raise TransferError('未平仓平台记录与原管理范围不匹配')
        binding = account_bindings(files, managed)
        if state.get('migration_accounts') not in (None, binding):
            raise TransferError('备份账户与原持仓账户不一致')
        state['migration_accounts'] = binding
        state['halted_reason'] = '换机导入的未平仓记录，等待平台实时核对'
        active_files.append(name)
    if len(active_files) > 1:
        raise TransferError('存在多份执行范围的未平仓记录，请先核对并统一管理范围后迁移')
    identities = set()
    for row in result['journal']:
        if (not isinstance(row, dict) or set(row) != JOURNAL_FIELDS or row['venue'] not in VENUES or
                not all(isinstance(row[key], str) and row[key] for key in ('account', 'client_id', 'intent')) or
                len(row['client_id']) > 128 or row['state'] not in ('terminal', 'unknown', 'submitting') or
                (row['result'] is not None and not isinstance(row['result'], str))):
            raise TransferError('订单防重记录格式无效')
        intent, receipt = json.loads(row['intent']), json.loads(row['result']) if row['result'] is not None else None
        if not isinstance(intent, dict) or (receipt is not None and not isinstance(receipt, dict)):
            raise TransferError('订单回执格式无效')
        json.dumps([intent, receipt], allow_nan=False)
        identity = (row['venue'], row['account'], row['client_id'])
        if identity in identities:
            raise TransferError('订单防重编号重复')
        identities.add(identity)
    if not isinstance(result['events'], list) or len(result['events']) > 50000:
        raise TransferError('成交历史格式无效或记录过多')
    for row in result['events']:
        if (not isinstance(row, dict) or set(row) != {'timestamp', 'event', 'detail'} or
                not isinstance(row['timestamp'], str) or not isinstance(row['event'], str) or
                not isinstance(row['detail'], dict)):
            raise TransferError('成交历史格式无效')
        datetime.fromisoformat(row['timestamp'])
    cached = result['platform_history']
    if cached is not None and (not isinstance(cached, dict) or not isinstance(cached.get('rows'), list) or
            any(not isinstance(row, dict) for row in cached['rows'])):
        raise TransferError('平台成交历史格式无效')
    return result


def portable_times(records):
    """Resolve each legacy local time on the source host, including historical DST."""
    result = copy.deepcopy(records)
    if result.get('time_basis') == 'utc':
        return result
    for state in result['states'].values():
        if state.get('last_trade_time'):
            state['last_trade_time'] = datetime.fromisoformat(state['last_trade_time']).astimezone(timezone.utc).isoformat()
        for row in state['positions']:
            for key in ('open_time', 'closed_time', 'close_started_time'):
                if row.get(key):
                    row[key] = datetime.fromisoformat(row[key]).astimezone(timezone.utc).isoformat()
    for row in result['events']:
        row['timestamp'] = datetime.fromisoformat(row['timestamp']).astimezone(timezone.utc).isoformat()
    result['time_basis'] = 'utc'
    return result


def restored_times(records):
    """Adapt portable absolute times to the strategy's local-naive datetimes once."""
    result = copy.deepcopy(records)
    if result.get('time_basis') != 'utc':
        return result
    def local(value):
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            raise TransferError('备份缺少明确时区，请在原电脑重新导出')
        return stamp.astimezone().replace(tzinfo=None).isoformat()
    for state in result['states'].values():
        if state.get('last_trade_time'):
            state['last_trade_time'] = local(state['last_trade_time'])
        for row in state['positions']:
            for key in ('open_time', 'closed_time', 'close_started_time'):
                if row.get(key):
                    row[key] = local(row[key])
    # Event timestamps remain absolute; history consumers already support offsets.
    for row in result['events']:
        if datetime.fromisoformat(row['timestamp']).tzinfo is None:
            raise TransferError('备份缺少明确时区，请在原电脑重新导出')
    result['time_basis'] = 'legacy_local'
    return result


def _event_export_sql(db, marks):
    indexes = {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='events'")}
    if {'idx_events_position_id', 'idx_events_execution_id'} <= indexes:
        # Drive point lookups from the small list of exported identities.
        # UNION deduplicates events which carry both linked identifiers.
        return f'''SELECT timestamp,event,detail FROM events WHERE event NOT IN ({marks}) AND id IN (
            SELECT e.id FROM transfer_ids AS t CROSS JOIN events AS e
            WHERE json_valid(e.detail) AND json_extract(e.detail,'$.position_id') IS NOT NULL
                AND json_extract(e.detail,'$.position_id')=t.id
            UNION
            SELECT e.id FROM transfer_ids AS t CROSS JOIN events AS e
            WHERE json_valid(e.detail) AND json_extract(e.detail,'$.execution_id') IS NOT NULL
                AND json_extract(e.detail,'$.execution_id')=t.id)
            ORDER BY id LIMIT 50001'''
    # Older stores remain readable; never migrate a user's database on export.
    return f'''SELECT timestamp,event,detail FROM events WHERE json_valid(detail) AND event NOT IN ({marks})
        AND (json_extract(detail,'$.position_id') IN (SELECT id FROM transfer_ids)
        OR json_extract(detail,'$.execution_id') IN (SELECT id FROM transfer_ids))
        ORDER BY id LIMIT 50001'''


def collect(root, files, read):
    states = {}
    for path in sorted((root / 'data').glob('hedge_state*.json')):
        name = path.relative_to(root).as_posix()
        if name in STATE_SCOPES:
            states[name] = json.loads(read(root, name))
        elif not path.name.endswith('.monitor.json'):
            raise TransferError('发现无法识别的持仓文件，请先核对后迁移')
    journal = []
    path = root / 'data/execution_orders.sqlite'
    if path.exists():
        if path.is_symlink() or path.parent.is_symlink():
            raise TransferError('订单记录不能是符号链接')
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
            db.row_factory = sqlite3.Row
            journal = [dict(row) for row in db.execute(
                'SELECT venue,account,client_id,intent,state,result FROM orders ORDER BY seq LIMIT 50001')]
        if len(journal) > 50000:
            raise TransferError('订单记录过多，请先归档历史后再迁移')
    events = []
    path = root / 'data/hedge_events.sqlite'
    if path.exists():
        if path.is_symlink() or path.parent.is_symlink():
            raise TransferError('成交历史不能是符号链接')
        from src.execution.history import OPTIONAL_DIAGNOSTIC_EVENTS
        ids = {(row.get('id') or '') for state in states.values() for row in state['positions']}
        executions = {(row.get('execution_id') or '') for state in states.values() for row in state['positions']}
        ids.discard(''); executions.discard('')
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
            # No type affinity: a TEXT-affinity join would coerce json_extract
            # and prevent SQLite from using the existing expression indexes.
            db.execute('CREATE TEMP TABLE transfer_ids(id PRIMARY KEY)')
            db.executemany('INSERT OR IGNORE INTO transfer_ids VALUES(?)', ((value,) for value in ids | executions))
            marks = ','.join('?' for _ in OPTIONAL_DIAGNOSTIC_EVENTS)
            for stamp, event, detail in db.execute(_event_export_sql(db, marks), tuple(OPTIONAL_DIAGNOSTIC_EVENTS)):
                events.append({'timestamp': stamp, 'event': event, 'detail': json.loads(detail)})
    history = read(root, 'data/platform-order-history.json', optional=True)
    return normalize({'states': states, 'journal': journal, 'events': events,
                      'platform_history': json.loads(history) if history else None}, files)


def recovery_console(records, timestamp):
    for name, state in records['states'].items():
        active = [row for row in state['positions'] if row.get('status') != 'closed']
        if active:
            return {'state': 'finished', 'running': False, 'started_at': timestamp,
                'finished_at': timestamp, 'venues': STATE_SCOPES[name],
                'execution_pair': [active[0]['variational_venue'], active[0]['lighter_venue']],
                'stop_requires_reconcile': True, 'stop_completed': False,
                'reconciliation_state': 'waiting',
                'note': '已导入原持仓；重启后自动只读核对，通过后可手动恢复监控，未发送订单'}
    return {'state': 'finished', 'running': False, 'started_at': timestamp, 'finished_at': timestamp,
            'venues': [], 'note': '已导入配置与历史记录；没有导入未平仓，实盘保持关闭'}


def merge_journal(root, rows):
    """Commit durable identities before publishing imported positions.

    On a later file-write failure these extra identities are deliberately
    retained: forgetting a possibly submitted order is less safe than retaining
    its original receipt. The durable stop remains in place in either case.
    """
    if not rows:
        return
    from src.execution.journal import OrderJournal
    journal = OrderJournal(root / 'data/execution_orders.sqlite')
    with closing(journal.connect()) as db, db:
        db.execute('BEGIN IMMEDIATE')
        for row in rows:
            old = db.execute('SELECT * FROM orders WHERE venue=? AND account=? AND client_id=?',
                             (row['venue'], row['account'], row['client_id'])).fetchone()
            if old:
                if (json.loads(old['intent']) != json.loads(row['intent']) or
                        (old['state'] != 'terminal' and old['state'] != row['state'])):
                    raise TransferError('本机订单与备份防重记录冲突，未覆盖')
                continue  # Preserve newer terminal evidence on the destination.
            db.execute('INSERT INTO orders(venue,account,client_id,intent,state,result) VALUES(?,?,?,?,?,?)',
                       tuple(row[key] for key in ('venue', 'account', 'client_id', 'intent', 'state', 'result')))


def merge_events(root, rows):
    if not rows:
        return
    from src.execution.history import TradeHistory
    history = TradeHistory(root / 'data/hedge_events.sqlite')
    if history.path.is_symlink() or history.path.parent.is_symlink():
        raise TransferError('成交历史不能是符号链接')
    history.prepare_indexes()
    with closing(sqlite3.connect(history.path, timeout=10)) as db, db:
        for row in rows:
            detail = json.dumps(row['detail'], ensure_ascii=False, allow_nan=False)
            # Compare decoded payloads so whitespace changes cannot duplicate receipts.
            existing = db.execute('SELECT detail FROM events WHERE event=? AND timestamp=?',
                                  (row['event'], row['timestamp']))
            if any(json.loads(item[0]) == row['detail'] for item in existing):
                continue
            db.execute('INSERT INTO events(timestamp,event,detail) VALUES(?,?,?)',
                       (row['timestamp'], row['event'], detail))
