"""Keep account sends ordered while different markets await receipts."""
import threading


class CloseDispatchBlocked(ValueError):
    pass


class CloseDispatch:
    def __init__(self, account_lock):
        self.lock = account_lock
        self.state_lock = threading.Lock()
        self.markets, self.uncertain, self.accepted_ids = {}, set(), set()

    def accepted_entries(self):
        with self.state_lock:
            return tuple(self.accepted_ids)

    def check_known(self):
        with self.state_lock:
            if self.uncertain:
                raise CloseDispatchBlocked('同账户有未确认提交，禁止继续发送订单')

    def market(self, symbol):
        with self.state_lock:
            return self.markets.setdefault(symbol, threading.RLock())

    def submission(self, client_id, validate=lambda: None):
        return _Submission(self, client_id, validate)

    def reconciled(self, client_id, result):
        if result.get('confirmed') is True:
            with self.state_lock:
                self.uncertain.discard(client_id)


class _Submission:
    def __init__(self, gate, client_id, validate):
        self.gate, self.client_id = gate, client_id
        self.validate = validate
        self.held, self.started, self.confirmed = False, False, False

    def __enter__(self):
        if self.held:
            return self
        self.gate.lock.acquire()
        self.held = True
        with self.gate.state_lock:
            blocked = bool(self.gate.uncertain)
        if blocked:
            self.release()
            raise CloseDispatchBlocked('同账户有未确认提交，禁止发送下一组平仓')
        try:
            self.validate()
        except Exception:
            self.release()
            raise
        return self

    def release(self):
        if self.held:
            self.held = False
            self.gate.lock.release()

    def recheck(self):
        self.gate.check_known()
        self.validate()

    def sending(self):
        self.started = True

    def accepted(self):
        with self.gate.state_lock:
            self.gate.accepted_ids.add(self.client_id)
        self.release()

    def complete(self, result):
        self.confirmed = result.get('confirmed') is True
        if self.started:
            with self.gate.state_lock:
                self.gate.accepted_ids.discard(self.client_id)
                if self.confirmed:
                    self.gate.uncertain.discard(self.client_id)
                else:
                    self.gate.uncertain.add(self.client_id)

    def __exit__(self, *args):
        if self.started:
            with self.gate.state_lock:
                self.gate.accepted_ids.discard(self.client_id)
                if self.confirmed:
                    self.gate.uncertain.discard(self.client_id)
                else:
                    self.gate.uncertain.add(self.client_id)
        self.release()
