"""Durable single-order ledger. Time never proves a submitted order is closed."""
from __future__ import annotations

import json
import re
import sqlite3
import time
import uuid
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
from pathlib import Path
from datetime import datetime, timedelta, timezone

from .limits import MAX_EXACT_INTEGER


class Rejected(Exception):
    pass


class EvidenceError(Exception):
    pass


def money_snapshot(balance):
    try:
        fields = {k: Decimal(str(balance[k])) for k in ('total_balance', 'topped_up_balance', 'granted_balance')}
    except (InvalidOperation, KeyError, TypeError, ValueError) as exc:
        raise EvidenceError('invalid_balance') from exc
    if not all(x.is_finite() and x >= 0 for x in fields.values()):
        raise EvidenceError('invalid_balance')
    return {k: str(v) for k, v in fields.items()}


class Ledger:
    def __init__(self, path: Path):
        self.path = path
        # Ensure the main file and SQLite sidecars are not world-readable on Linux.
        if not path.exists():
            path.touch(mode=0o600, exist_ok=True)
        path.chmod(0o600)
        with self.tx() as db:
            version = db.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0, 1, 2, 3):
                raise RuntimeError('unsupported ledger schema version')
            if version == 0 and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='orders'").fetchone():
                # Rebuild the legacy CHECK in the same transaction. Preserve
                # order IDs, receipts, timestamps, evidence and pending locks.
                db.execute('ALTER TABLE orders RENAME TO orders_v0')
                self._create_orders(db)
                fields = ('id, source_message, adapter, group_id, user_id, amount, day, '
                          'created, completed, expires, alerted, state, phase, platform_id, '
                          'platform_status, before, after, history_before, reason, private_message, charged')
                db.execute(f'INSERT INTO orders ({fields}) SELECT {fields} FROM orders_v0')
                db.execute('DROP TABLE orders_v0')
            else:
                self._create_orders(db)
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS single_pending ON orders((1)) WHERE state='pending'")
            db.execute('CREATE INDEX IF NOT EXISTS day_limits ON orders(day, user_id, group_id, charged)')
            if version < 2:
                db.execute("ALTER TABLE orders ADD COLUMN payment_method TEXT CHECK(payment_method IN ('wechat','alipay'))")
            if version < 3:
                db.execute('ALTER TABLE orders ADD COLUMN balance_other_credits TEXT')
                db.execute('PRAGMA user_version=3')

    @staticmethod
    def _create_orders(db):
        db.execute('''CREATE TABLE IF NOT EXISTS orders (
            id TEXT PRIMARY KEY, source_message TEXT NOT NULL UNIQUE,
            adapter TEXT NOT NULL, group_id TEXT NOT NULL, user_id TEXT NOT NULL,
            amount INTEGER NOT NULL CHECK(typeof(amount)='integer' AND amount > 0), day TEXT NOT NULL,
            created REAL NOT NULL, completed REAL, expires REAL, alerted REAL,
            state TEXT NOT NULL CHECK(state IN ('pending','paid','failed','expired','cancelled')),
            phase TEXT NOT NULL CHECK(phase IN ('preflight','submitting','tracking','done')),
            platform_id TEXT UNIQUE, platform_status TEXT, before TEXT, after TEXT, history_before TEXT,
            reason TEXT, private_message TEXT, charged INTEGER NOT NULL DEFAULT 0
        )''')

    @contextmanager
    def tx(self):
        db = sqlite3.connect(self.path, timeout=2, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute('PRAGMA synchronous=FULL')
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.execute('COMMIT')
        finally:
            db.close()

    def reserve(self, *, adapter, group, user, amount, message,
                user_count: int | None, user_amount: int | None, group_amount: int | None):
        if type(amount) is not int or not 1 <= amount <= MAX_EXACT_INTEGER:
            raise Rejected('金额超出允许范围。')
        now = time.time()
        day = datetime.fromtimestamp(now, timezone(timedelta(hours=8))).date().isoformat()
        with self.tx() as db:
            if db.execute('SELECT 1 FROM orders WHERE source_message=?', (message,)).fetchone():
                raise Rejected('这条指令已处理，请勿重复发送。')
            if db.execute("SELECT 1 FROM orders WHERE state='pending'").fetchone():
                raise Rejected('已有一笔充值正在核对，不排队；平台确认结束后才能新建。')
            if user_count is not None or user_amount is not None:
                matching = db.execute('SELECT amount FROM orders WHERE day=? AND user_id=? AND charged=1', (day, user)).fetchall()
                if user_count is not None and len(matching) >= user_count:
                    raise Rejected('你已达到今日充值次数上限。')
                if user_amount is not None and sum(r[0] for r in matching) + amount > user_amount:
                    raise Rejected('这笔金额会超过你的今日充值额度。')
            if group_amount is not None:
                matching = db.execute('SELECT amount FROM orders WHERE day=? AND group_id=? AND charged=1', (day, group))
                if sum(r[0] for r in matching) + amount > group_amount:
                    raise Rejected('这笔金额会超过本群的今日充值额度。')
            oid = uuid.uuid4().hex
            db.execute('''INSERT INTO orders(id, source_message, adapter, group_id, user_id, amount, day, created, state, phase)
                       VALUES(?,?,?,?,?,?,?,?,'pending','preflight')''', (oid, message, adapter, group, user, amount, day, now))
            return oid

    def recover_preflight(self):
        with self.tx() as db:
            db.execute("UPDATE orders SET state='failed',phase='done',reason='restart_before_submit',completed=? WHERE state='pending' AND phase='preflight'", (time.time(),))

    def fail_preflight(self, oid, reason):
        with self.tx() as db:
            db.execute("UPDATE orders SET state='failed',phase='done',reason=?,completed=? WHERE id=? AND phase='preflight' AND state='pending'", (reason, time.time(), oid))

    def submitting(self, oid, before, history_before):
        baseline = json.dumps(money_snapshot(before))
        stamp = time.time()
        with self.tx() as db:
            cur = db.execute("UPDATE orders SET phase='submitting',before=?,history_before=?,expires=?,charged=1 WHERE id=? AND phase='preflight' AND state='pending'", (baseline, json.dumps(history_before), stamp+900, oid))
            if cur.rowcount != 1:
                raise EvidenceError('reservation_lost')
            return stamp

    def bind(self, oid, platform_id):
        if not isinstance(platform_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{6,128}', platform_id):
            raise EvidenceError('invalid_platform_id')
        with self.tx() as db:
            cur = db.execute("UPDATE orders SET platform_id=?,phase='tracking' WHERE id=? AND phase='submitting' AND state='pending'", (platform_id, oid))
            if cur.rowcount != 1:
                raise EvidenceError('missing_submit_marker')

    def note_delivery(self, oid, message_id):
        with self.tx() as db:
            db.execute('UPDATE orders SET private_message=? WHERE id=?', (str(message_id), oid))

    def observe(self, oid, platform_id, status, after=None, *, method=None, other_credits=None):
        method = method if method in ('wechat', 'alipay') else None
        with self.tx() as db:
            row = db.execute("SELECT * FROM orders WHERE id=? AND state='pending' AND phase='tracking'", (oid,)).fetchone()
            if not row or not platform_id or row['platform_id'] != platform_id:
                raise EvidenceError('order_mismatch')
            prior = row['platform_status']
            if status not in {'In progress', 'Success', 'Cancelled', 'Failed'}:
                raise EvidenceError('unknown_platform_state')
            if prior == 'Success' and status != 'Success':
                raise EvidenceError('contradictory_platform_state')
            state = {'Cancelled': 'cancelled', 'Failed': 'failed'}.get(status, 'pending')
            after_json = None
            credits_json = None
            if status == 'Success' and after is not None:
                snap = money_snapshot(after)
                after_json = json.dumps(snap)
                before = json.loads(row['before'])
                delta = Decimal(snap['topped_up_balance']) - Decimal(before['topped_up_balance'])
                if other_credits is not None:
                    # Subtract the full nominal amount of every other credit,
                    # not an estimate of how much of that credit remains.
                    other_total = sum(map(Decimal, other_credits.values()), Decimal(0))
                    credits_json = json.dumps(other_credits, sort_keys=True)
                    if 0 < delta - other_total <= Decimal(row['amount']):
                        state = 'paid'
            db.execute('UPDATE orders SET platform_status=?,after=coalesce(?,after),'
                       'balance_other_credits=CASE WHEN ? IS NULL THEN balance_other_credits ELSE ? END,'
                       'payment_method=?,state=?,phase=?,completed=? WHERE id=?',
                       (status, after_json, after_json, credits_json, method, state,
                        'tracking' if state=='pending' else 'done', None if state=='pending' else time.time(), oid))
            return state

    def active(self):
        with self.tx() as db:
            row = db.execute("SELECT * FROM orders WHERE state='pending'").fetchone()
            return dict(row) if row else None

    def recent_for(self, adapter, group, user):
        with self.tx() as db:
            row = db.execute('SELECT * FROM orders WHERE adapter=? AND group_id=? AND user_id=? ORDER BY created DESC LIMIT 1', (adapter, group, user)).fetchone()
            return dict(row) if row else None

    def recent(self, limit=5):
        with self.tx() as db:
            return [dict(row) for row in db.execute('SELECT * FROM orders ORDER BY created DESC LIMIT ?', (limit,))]

    def mark_alerted(self, oid):
        with self.tx() as db:
            db.execute('UPDATE orders SET alerted=? WHERE id=?', (time.time(), oid))
