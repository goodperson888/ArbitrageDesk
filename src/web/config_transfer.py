"""User-triggered, encrypted configuration migration. No exchange requests."""
from contextlib import closing
import base64
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import tempfile
from datetime import datetime, timezone

import yaml
from dotenv import dotenv_values
from src.common.platform_support import open_private_read, private_fchmod
from src.web.local_credentials import NAMES, RH_NAMES, STANDX_NAMES, ARCUS_NAMES


MAGIC = b'ARBDESK-BACKUP\x00\x01'
MAX_BACKUP_BYTES = 16 * 1024 * 1024
MAX_REQUEST_BYTES = 24 * 1024 * 1024
CONFIG_FILES = ('.env', 'config/config.yaml', 'config/variational-execution.local.json')
ENV_NAMES = frozenset(NAMES + RH_NAMES + STANDX_NAMES + ARCUS_NAMES + (
    'VARIATIONAL_WALLET_ADDRESS', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'NO_PROXY',
    'http_proxy', 'https_proxy', 'all_proxy', 'no_proxy'))
PREF_KEYS = ('arbdesk.crossVenuePrefs', 'desk.detailChart.lines.v1')
FILTER_KEYS = frozenset(('selectedVenues', 'selectedSymbols', 'excludedSymbols', 'symbolMode',
    'refreshMs', 'historyWindow', 'spreadMinBps', 'spreadMaxBps', 'reversionWindow',
    'reversionMinCount', 'reversionMinDeviationBps', 'reversionMaxAge', 'reversionRecencyMode',
    'reversionMinSamples', 'reversionTargetMode'))


class TransferError(ValueError):
    """Fixed, non-secret messages safe to display in the UI."""


def _json(data):
    return json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')


def _plain_tree(value, depth=0, budget=None):
    budget = [500000] if budget is None else budget
    budget[0] -= 1
    if depth > 24 or budget[0] < 0:
        raise TransferError('配置嵌套过深')
    if type(value) is dict:
        if any(type(key) is not str for key in value):
            raise TransferError('配置字段格式无效')
        for child in value.values():
            _plain_tree(child, depth + 1, budget)
    elif type(value) is list:
        for child in value:
            _plain_tree(child, depth + 1, budget)
    elif value is not None and type(value) not in (str, int, float, bool):
        raise TransferError('配置包含不支持的数据类型')
    try:
        if depth == 0:
            _json(value)
    except (ValueError, OverflowError):
        raise TransferError('配置包含无效数值') from None


def preferences(value):
    if not isinstance(value, dict) or not set(value) <= set(PREF_KEYS):
        raise TransferError('页面偏好格式无效')
    _plain_tree(value)
    if len(_json(value)) > 64 * 1024:
        raise TransferError('页面偏好过大')
    cleaned = {}
    for key, fields in value.items():
        if not isinstance(fields, dict):
            raise TransferError('页面偏好格式无效')
        if key == PREF_KEYS[0]:
            cleaned[key] = {k: v for k, v in fields.items() if k in FILTER_KEYS}
        else:
            cleaned[key] = {k: v for k, v in fields.items() if type(v) is bool and len(k) < 100}
    return cleaned


def _read(root, relative, optional=False):
    path = Path(root) / relative
    # Parent directories are checked as well as the final private file.
    if Path(root).is_symlink():
        raise TransferError('迁移文件不能是符号链接')
    current = Path(root)
    for part in Path(relative).parts:
        current = current / part
        if current.is_symlink():
            raise TransferError('迁移文件不能是符号链接')
    try:
        with os.fdopen(open_private_read(path), 'rb') as handle:
            raw = handle.read(MAX_BACKUP_BYTES + 1)
        if len(raw) > MAX_BACKUP_BYTES:
            raise TransferError('配置文件过大')
        return raw
    except FileNotFoundError:
        if optional:
            return None
        raise TransferError('缺少已保存的配置文件') from None
    except (OSError, ValueError) as exc:
        if isinstance(exc, TransferError):
            raise
        raise TransferError('无法安全读取配置文件') from None


def _env(raw):
    values = dotenv_values(stream=io.StringIO(raw.decode('utf-8')), interpolate=False)
    return {key: value for key, value in values.items() if key in ENV_NAMES and value is not None}


def _normalized(payload):
    if (not isinstance(payload, dict) or type(payload.get('schema')) is not int or
            payload['schema'] not in (1, 2, 3) or set(payload) !=
            ({'schema', 'created_at', 'files', 'preferences'} | ({'trading'} if payload['schema'] in (2, 3) else set()))):
        raise TransferError('不支持的备份格式或版本')
    _plain_tree(payload)
    try:
        stamp = datetime.fromisoformat(payload['created_at'])
        if stamp.tzinfo is None:
            raise ValueError()
    except (ValueError, TypeError):
        raise TransferError('备份时间格式无效') from None
    files = payload['files']
    if not isinstance(files, dict) or set(files) != set(CONFIG_FILES):
        raise TransferError('备份包含不支持的文件')
    if any(not isinstance(value, dict) for value in files.values()):
        raise TransferError('备份配置格式无效')
    env = files['.env']
    if not set(env) <= ENV_NAMES or any(not isinstance(v, str) or len(v) > 8192 or
            any(ord(c) < 32 for c in v) for v in env.values()):
        raise TransferError('平台密钥或网络配置格式无效')
    result = copy.deepcopy(payload)
    config = result['files']['config/config.yaml']
    if not isinstance(config.get('strategy'), dict):
        raise TransferError('缺少有效的策略配置')
    config['strategy']['mode'] = 'monitor'
    config['strategy']['state_path'] = 'data/hedge_state.json'
    from src.common.config_loader import ConfigLoader
    try:
        ConfigLoader.validate_strategy(config)
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
        # A parser/validator error may contain a restored field value. Return
        # a fixed message; reject the whole backup before writing any file.
        raise TransferError('备份策略参数无效或与当前版本不兼容，请在原电脑检查并重新导出') from None
    profile = result['files']['config/variational-execution.local.json']
    # Verification belongs to one machine/account check, never to a backup.
    for key in list(profile):
        if key.endswith(('_verified', '_checked_at', '_key_digest')):
            profile.pop(key)
    profile.update(live_enabled=False, account_verified=False, receipt_schema_verified=False,
                   lighter_fee_verified=False, browser_debugger_address=None, account_id=None)
    if isinstance(profile.get('response_schema'), dict):
        profile['response_schema']['executable_quote_verified'] = False
    result['preferences'] = preferences(payload['preferences'])
    if result['schema'] in (2, 3):
        from src.execution import position_transfer
        try:
            result['trading'] = position_transfer.normalize(payload['trading'], result['files'])
            if result['schema'] == 3:
                if result['trading'].get('time_basis') != 'utc':
                    raise position_transfer.TransferError('备份缺少明确时区，请在原电脑重新导出')
                position_transfer.restored_times(result['trading'])
        except position_transfer.TransferError as exc:
            raise TransferError(str(exc)) from None
        except (ValueError, TypeError, KeyError, AttributeError):
            raise TransferError('持仓备份格式无效') from None
    return result


def collect(root, prefs, include_positions=False):
    """Read only the allowlist; never collect process env, orders or cookies."""
    try:
        env = _env(_read(root, '.env', optional=True) or b'')
        config = yaml.safe_load(_read(root, 'config/config.yaml'))
        profile = json.loads(_read(root, 'config/variational-execution.local.json', optional=True) or b'{}')
        payload = {'schema': 1, 'created_at': datetime.now(timezone.utc).isoformat(),
            'files': dict(zip(CONFIG_FILES, (env, config, profile))), 'preferences': prefs}
        if include_positions:
            from src.execution import position_transfer
            try:
                records = position_transfer.collect(Path(root), payload['files'], _read)
                payload.update(schema=3, trading=position_transfer.portable_times(records))
            except position_transfer.TransferError as exc:
                raise TransferError(str(exc)) from None
        return _normalized(payload)
    except TransferError:
        raise
    except (ValueError, TypeError, RecursionError, UnicodeError, yaml.YAMLError):
        raise TransferError('已保存的配置无法备份，请检查文件格式') from None


def _key(password, salt):
    if not isinstance(password, str) or not 12 <= len(password) <= 256:
        raise TransferError('备份密码须为 12–256 个字符')
    from cryptography.hazmat.primitives.kdf.scrypt import Scrypt
    return Scrypt(salt=salt, length=32, n=2**15, r=8, p=1).derive(password.encode('utf-8'))


def seal(payload, password):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    raw = _json(_normalized(payload))
    if len(raw) > MAX_BACKUP_BYTES - 128:
        raise TransferError('配置备份过大')
    salt, nonce = secrets.token_bytes(16), secrets.token_bytes(12)
    header = MAGIC + salt + nonce
    return header + AESGCM(_key(password, salt)).encrypt(nonce, raw, header)


def open_backup(encoded, password):
    from cryptography.exceptions import InvalidTag
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    try:
        if not isinstance(encoded, str) or len(encoded) > MAX_BACKUP_BYTES * 4 // 3 + 4:
            raise TransferError('备份文件过大或格式无效')
        raw = base64.b64decode(encoded, validate=True)
        header_size = len(MAGIC) + 28
        if len(raw) < header_size + 16 or len(raw) > MAX_BACKUP_BYTES or not raw.startswith(MAGIC):
            raise TransferError('请选择本程序导出的加密备份文件')
        header, salt, nonce = raw[:header_size], raw[len(MAGIC):len(MAGIC)+16], raw[len(MAGIC)+16:header_size]
        clear = AESGCM(_key(password, salt)).decrypt(nonce, raw[header_size:], header)
        payload = _normalized(json.loads(clear))
        return payload, hashlib.sha256(raw).hexdigest()
    except TransferError:
        raise
    except (InvalidTag, ValueError, TypeError, UnicodeError, RecursionError):
        raise TransferError('密码错误或备份文件已损坏，未修改本机配置') from None


def summary(payload):
    env = payload['files']['.env']
    venues = [label for label, name in (('Lighter 主网', NAMES[2]), ('Lighter RH', RH_NAMES[2]),
        ('StandX', STANDX_NAMES[1]), ('Arcus', ARCUS_NAMES[2])) if env.get(name)]
    rows = [row for state in payload.get('trading', {}).get('states', {}).values() for row in state['positions']]
    active = [row for row in rows if row.get('status') != 'closed']
    return {'created_at': payload['created_at'], 'sections': ['交易策略', '网络与平台设置', '平台密钥', '页面偏好'] +
            (['持仓与订单记录'] if payload['schema'] in (2, 3) else []),
            'time_note': ('持仓时间将按新电脑时区转换。' if payload['schema'] == 3 else
                          '旧版持仓备份不含来源时区；跨时区换机请先在原电脑重新导出。' if rows else ''),
            'open_positions': len(active), 'closed_positions': len(rows) - len(active),
            'reconciliation_required': bool(active),
            'credential_platforms': venues, 'restart_required': True, 'live_enabled': False}


def pending_state(root):
    """Fail closed on unreadable local trading state; never contact an account."""
    root = Path(root)
    paths = list((root / 'data').glob('hedge_state*.json'))
    if len(paths) > 1000:
        return True
    try:
        for path in paths:
            if path.name.endswith('.monitor.json'):
                continue
            state = json.loads(_read(root, str(path.relative_to(root))))
            if any(row.get('status') != 'closed' for row in state.get('positions', [])):
                return True
        path = root / 'data/execution_orders.sqlite'
        if path.exists():
            if path.is_symlink() or path.parent.is_symlink():
                return True
            with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=1)) as db, db:
                if db.execute("SELECT 1 FROM orders WHERE state IN ('submitting','unknown') LIMIT 1").fetchone():
                    return True
        return False
    except (OSError, ValueError, TypeError, AttributeError, sqlite3.Error):
        return True


def _write_private(path, content):
    fd, temporary = tempfile.mkstemp(prefix='.config-transfer-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            private_fchmod(handle.fileno())
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def restore(root, payload):
    """Replace the allowlist under the caller's runtime lease, rolling back on error."""
    root = Path(root)
    payload = _normalized(payload)
    env = payload['files']['.env']
    old_env = (_read(root, '.env', optional=True) or b'').decode('utf-8')
    values = {key: value for key, value in dotenv_values(stream=io.StringIO(old_env),
              interpolate=False).items() if key not in ENV_NAMES and value is not None}
    values.update(env)
    lines = []
    for key, value in sorted(values.items()):
        if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', key):
            raise TransferError('本机环境文件含不支持的字段，未导入')
        lines.append(key + "='" + value.replace('\\', '\\\\').replace("'", "\\'") + "'")
    writes = {'.env': ('\n'.join(lines) + '\n').encode('utf-8'),
        'config/config.yaml': yaml.safe_dump(payload['files']['config/config.yaml'], allow_unicode=True).encode('utf-8'),
        'config/variational-execution.local.json': _json(payload['files']['config/variational-execution.local.json']),
        'data/platform-verification.json': b'{}',
        'data/STOP_EXECUTION': b'Configuration imported; verify accounts before trading.\n'}
    trading = payload.get('trading')
    if trading is not None:
        from src.execution import position_transfer
        trading = position_transfer.restored_times(trading)
        for name, state in trading['states'].items():
            old = _read(root, name, optional=True)
            if old:
                existing = json.loads(old)
                imported_ids = {row['id'] for row in state['positions']}
                state['positions'].extend(row for row in existing.get('positions', [])
                    if row.get('id') not in imported_ids)
            writes[name] = _json(state)
        console = position_transfer.recovery_console(trading, datetime.now(timezone.utc).isoformat())
        if console:
            writes['data/console_execution.json'] = _json(console)
        if trading['platform_history'] is not None:
            cached = trading['platform_history']
            old = _read(root, 'data/platform-order-history.json', optional=True)
            if old:
                existing = json.loads(old)
                identities = {(row.get('venue'), row.get('order_id')) for row in cached['rows']}
                cached['rows'].extend(row for row in existing.get('rows', [])
                    if (row.get('venue'), row.get('order_id')) not in identities)
            writes['data/platform-order-history.json'] = _json(cached)
    originals = {name: _read(root, name, optional=True) for name in writes}
    completed = []
    try:
        # Durable stop is written first so a crash cannot enable a mixed configuration.
        for name in ('data/STOP_EXECUTION', *[key for key in writes if key != 'data/STOP_EXECUTION']):
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            _write_private(path, writes[name])
            completed.append(name)
            if name == 'data/STOP_EXECUTION' and trading is not None:
                # Make duplicate-prevention durable before exposing any imported position.
                journal_path = root / 'data/execution_orders.sqlite'
                if journal_path.is_symlink() or journal_path.parent.is_symlink():
                    raise ValueError('订单记录不能是符号链接')
                position_transfer.merge_journal(root, trading['journal'])
                position_transfer.merge_events(root, trading['events'])
    except (OSError, ValueError, sqlite3.Error):
        for name in reversed(completed):
            if name == 'data/STOP_EXECUTION':
                continue
            if originals[name] is None:
                (root / name).unlink(missing_ok=True)
            else:
                _write_private(root / name, originals[name])
        raise TransferError('导入写入失败，已尝试恢复原配置；请保留停止保护并检查磁盘权限') from None
    return payload['preferences']
