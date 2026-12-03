"""Bounded local diagnostic records with no request bodies or exception messages."""
import os
import sqlite3
import threading
import time
import uuid
from collections import deque
from contextlib import closing
from pathlib import Path
from src.common.market_data import utc_now

MESSAGES = {
    'SERVICE_STARTED': '本地监控服务已启动，实盘执行关闭',
    'HTTP_REJECTED': '本地接口拒绝请求；根据接口路径和状态码定位',
    'UNHANDLED_ERROR': '服务异常；已记录调用位置，未记录请求内容',
    'REFERENCE_FAILED': '参考行情刷新失败',
    'SAMPLE_FAILED': '行情历史采样失败',
    'BOOK_FAILED': 'Lighter 盘口刷新失败',
    'FEED_INIT_FAILED': 'Lighter 实时流初始化失败',
    'LIGHTER_VERIFIED': 'Lighter 只读鉴权通过，未发送订单',
    'LIGHTER_VERIFY_FAILED': 'Lighter 只读鉴权失败，查看密钥连接面板的诊断',
    'LIGHTER_RH_VERIFIED': 'Lighter RH 只读鉴权通过，未发送订单',
    'ARCUS_VERIFIED': 'Arcus 只读鉴权通过，未发送订单',
    'STANDX_VERIFIED': 'StandX 只读鉴权通过，未发送订单',
    'CONFIG_BACKUP_EXPORTED': '已导出加密备份，未发送订单',
    'CONFIG_BACKUP_IMPORTED': '已导入备份，需重启并重新核对账户',
    'NETWORK_PROXY_UPDATED': '已更新本机网络代理配置',
    'CAPTURE_RECEIVED': '已收到并保存手动提交响应，HTTP 成功不代表成交',
    'EXECUTION_STARTED': '用户发起单次执行，查看执行历史与账户确认成交',
    'EXECUTION_FINISHED': '单次执行进程退出；不代表已平仓',
    'EXECUTION_FAILED': '执行进程失败或未启动；不重试，需核对账户和执行历史',
    'EXECUTION_STOP_REQUESTED': '用户请求停止新开仓；不代表已平仓',
    'EXECUTION_STOP_RESET': '只读账户核对通过，已解除停止；未启用实盘、未下单',
    'EXECUTION_STOP_RESET_BLOCKED': '解除停止检查未通过；查看账户、挂单及未核对订单',
    'EXECUTION_CHECKED': '完成只读实盘条件检查；没有发送订单',
    'EXECUTION_MONITOR_STARTED': '已启动持仓监控进程，查看执行状态确认接管结果',
    'EXECUTION_WAIT_ONCE_STARTED': '已启动等待机会的单次执行进程',
    'EXECUTION_ROUTE_FALLBACK': '已切换候选平台组合，查看执行状态确认结果',
    'EXECUTION_ENTRIES_RESUMED': '已恢复新开仓扫描，原持仓继续监控',
    'EXECUTION_PAIR_RESUME_READY': '原持仓只读核对通过，可以恢复监控',
    'EXECUTION_PAIR_AUTO_RECONCILED': '已自动完成原持仓的只读核对',
    'EXECUTION_PAIR_RECONCILED': '已完成双平台持仓只读核对，未发送订单',
    'EXECUTION_PAIR_RECONCILE_BLOCKED': '双平台持仓只读核对未通过，停止状态保留',
    'PLATFORM_HISTORY_READ': '已按需读取平台成交历史，未发送订单',
    'DIAGNOSTICS_STORAGE_FAILED': '诊断日志暂时无法写盘，暂存于内存；请检查磁盘空间与目录权限',
}


class Diagnostics:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = threading.RLock()
        self.last = {}
        self.pending = deque(maxlen=200)
        self.storage_failure = None

    def _connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_WRONLY, 0o600)
        os.close(fd)
        self.path.chmod(0o600)
        # Diagnostics must not hold up control requests behind a locked database.
        db = sqlite3.connect(self.path, timeout=.05)
        try:
            db.execute('CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY, at TEXT, code TEXT, route TEXT, status INTEGER, event_id TEXT, location TEXT)')
        except sqlite3.Error:
            db.close()
            raise
        return db

    def _storage_failed(self):
        if self.storage_failure is None:
            self.storage_failure = dict(at=utc_now(), code='DIAGNOSTICS_STORAGE_FAILED',
                route=None, status=None, event_id=uuid.uuid4().hex[:12], location=None)

    def _flush(self, db, rows=()):
        buffered = list(self.pending)
        if self.storage_failure is not None:
            buffered.append(self.storage_failure)
        buffered.extend(rows)
        if buffered:
            db.executemany('INSERT INTO events(at,code,route,status,event_id,location) VALUES(?,?,?,?,?,?)',
                           [(row['at'], row['code'], row['route'], row['status'],
                             row['event_id'], row['location']) for row in buffered])
            db.execute('DELETE FROM events WHERE seq <= (SELECT COALESCE(MAX(seq),0)-2000 FROM events)')

    def _flushed(self):
        self.pending.clear()
        self.storage_failure = None

    def record(self, code, route=None, status=None, event_id=None, exc=None):
        if code not in MESSAGES:
            return
        # All caller-supplied paths are Flask route templates, never URL queries.
        route = route if isinstance(route, str) and route.startswith('/api/') and len(route) < 100 else None
        status = status if type(status) is int and 100 <= status <= 599 else None
        event_id = event_id or uuid.uuid4().hex[:12]
        location = None
        if exc is not None:
            import traceback
            frames = traceback.extract_tb(exc.__traceback__)[-4:]
            location = ' → '.join(f'{Path(f.filename).name}:{f.lineno}:{f.name}' for f in frames)
        with self.lock:
            key = (code, route, status)
            now = time.monotonic()
            if now - self.last.get(key, -100) < 10:
                return
            self.last[key] = now
            row = dict(at=utc_now(), code=code, route=route, status=status,
                       event_id=event_id, location=location)
            try:
                with closing(self._connect()) as db, db:
                    self._flush(db, [row])
                self._flushed()
            except (OSError, sqlite3.Error):
                # Never turn a successful stop/import into an HTTP failure
                # because its optional diagnostic record could not be saved.
                self.pending.append(row)
                self._storage_failed()

    def recent(self, limit=40):
        limit = max(0, min(limit, 200))
        with self.lock:
            try:
                with closing(self._connect()) as db, db:
                    self._flush(db)
                    db.row_factory = sqlite3.Row
                    rows = [dict(row) for row in db.execute(
                        'SELECT * FROM events ORDER BY seq DESC LIMIT ?', (limit,))]
                self._flushed()
            except (OSError, sqlite3.Error):
                self._storage_failed()
                rows = [self.storage_failure] + list(reversed(self.pending))
                rows = [dict(row, seq=None) for row in rows[:limit]]
            return [{**row, 'message': MESSAGES.get(row['code'], '未知诊断代码')}
                    for row in rows]
