import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from plugin.ledger import EvidenceError, Ledger, Rejected
from plugin.limits import FIELDS, MAX_EXACT_INTEGER, LimitConfigError, Limits
from plugin.platform_client import Platform, PlatformError, configured_key


def bal(topped):
    return {'total_balance': topped, 'topped_up_balance': topped, 'granted_balance': '0'}


class LedgerTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        self.path = Path(self.root.name) / 'orders.sqlite3'
        self.db = Ledger(self.path)

    def reserve(self, seq, user='10001', group='20001'):
        return self.db.reserve(adapter='qq', group=group, user=user, amount=1, message=str(seq), user_count=1, user_amount=2, group_amount=2)

    def tracking(self):
        oid = self.reserve(1)
        self.db.submitting(oid, bal('1.00'), ['history-A'])
        self.db.bind(oid, 'vendor-B')
        return oid

    def test_global_lock_no_queue(self):
        def try_one(i):
            try:
                return self.reserve(i, str(i), str(i))
            except Rejected:
                return None
        with ThreadPoolExecutor(max_workers=8) as pool:
            winners = [x for x in pool.map(try_one, range(8)) if x]
        self.assertEqual(len(winners), 1)
        self.assertEqual(self.db.active()['id'], winners[0])

    def test_preflight_restart_does_not_charge(self):
        self.reserve(1)
        self.db = Ledger(self.path)
        self.db.recover_preflight()
        self.assertIsNone(self.db.active())
        self.reserve(2)

    def test_submit_marker_survives_restart(self):
        oid = self.reserve(1)
        self.db.submitting(oid, bal('1.00'), ['history-A'])
        self.db = Ledger(self.path)
        self.db.recover_preflight()
        self.assertEqual(self.db.active()['id'], oid)
        self.assertEqual(json.loads(self.db.active()['history_before']), ['history-A'])
        with self.assertRaises(Rejected):
            self.reserve(2, '10002')

    def test_time_and_mismatched_id_never_unlock(self):
        oid = self.tracking()
        with self.assertRaises(EvidenceError):
            self.db.observe(oid, 'vendor-C', 'Cancelled')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'In progress', bal('2')), 'pending')
        with self.assertRaises(Rejected):
            self.reserve(2, '10002')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Cancelled'), 'cancelled')
        self.assertIsNone(self.db.active())

    def test_paid_requires_both(self):
        oid = self.tracking()
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success'), 'pending')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success', bal('1')), 'pending')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success', bal('3'), method='alipay', other_credits={}), 'pending')
        self.assertEqual(self.db.active()['payment_method'], 'alipay')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success', bal('1.50'), other_credits={'other-A': '1'}), 'pending')
        self.assertIsNotNone(self.db.active()['after'])
        with self.assertRaises(EvidenceError):
            self.db.observe(oid, 'vendor-B', 'Cancelled')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success', bal('2.90'), method='unknown', other_credits={'other-A': '1'}), 'paid')
        self.assertIsNone(self.db.recent()[0]['payment_method'])
        self.assertEqual(json.loads(self.db.recent()[0]['balance_other_credits']), {'other-A': '1'})
        self.assertEqual(json.loads(self.db.recent()[0]['after'])['topped_up_balance'], '2.90')

    def test_daily_switches_are_independent_and_keep_the_global_lock(self):
        kwargs = dict(adapter='qq', group='20001', user='10001', amount=30,
                      user_count=None, user_amount=None, group_amount=None)
        oid = self.db.reserve(message='large-1', **kwargs)
        with self.assertRaisesRegex(Rejected, '不排队'):
            self.db.reserve(message='large-2', **kwargs)
        self.db.submitting(oid, bal('1'), [])
        self.db.bind(oid, 'vendor-B')
        self.db.observe(oid, 'vendor-B', 'Cancelled')
        for field, text in [('user_count', '次数上限'), ('user_amount', '你的今日充值额度'),
                            ('group_amount', '本群的今日充值额度')]:
            with self.subTest(field=field), self.assertRaisesRegex(Rejected, text):
                self.db.reserve(message='large-limit', **dict(kwargs, **{field: 1}))
        self.db.reserve(message='large-3', **kwargs)

    def test_legacy_migration_preserves_rows_and_allows_larger_amounts(self):
        old = Path(self.root.name) / 'legacy.sqlite3'
        with closing(sqlite3.connect(old)) as db, db, closing(sqlite3.connect(self.path)) as template:
            # Recreate the legacy layout and its former cap, before the schema version was introduced.
            for sql, in template.execute("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND tbl_name='orders' ORDER BY type DESC"):
                db.execute(sql.replace("typeof(amount)='integer' AND amount > 0", 'amount BETWEEN 1 AND 10')
                           .replace(", payment_method TEXT CHECK(payment_method IN ('wechat','alipay'))", '')
                           .replace(', balance_other_credits TEXT', ''))
            db.execute("INSERT INTO orders (id,source_message,adapter,group_id,user_id,amount,day,created,state,phase,platform_id,platform_status,before,after,private_message) VALUES ('paid','m1','qq','group','user',1,'day',1,'paid','done','vendor-A','Success','b1','b2','mid')")
            db.execute("INSERT INTO orders (id,source_message,adapter,group_id,user_id,amount,day,created,state,phase,platform_id) VALUES ('pending','m2','qq','group','user',2,'day',2,'pending','tracking','vendor-B')")
            original = db.execute('SELECT * FROM orders ORDER BY id').fetchall()
        migrated = Ledger(old)
        with closing(sqlite3.connect(old)) as db, db:
            self.assertEqual(db.execute('SELECT * FROM orders ORDER BY id').fetchall(), [r + (None, None) for r in original])
            self.assertEqual(db.execute('PRAGMA user_version').fetchone()[0], 3)
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE orders SET state='pending' WHERE id='paid'")
        self.assertEqual(migrated.active()['id'], 'pending')
        migrated.observe('pending', 'vendor-B', 'Cancelled')
        oid = migrated.reserve(adapter='qq', group='group', user='user', amount=25, message='m3',
                               user_count=None, user_amount=None, group_amount=None)
        self.assertEqual(Ledger(old).active()['id'], oid)
        self.assertEqual(Ledger(old).active()['amount'], 25)

    def test_limits_count_platform_attempts(self):
        oid = self.tracking()
        self.db.observe(oid, 'vendor-B', 'Failed')
        with self.assertRaises(Rejected):
            self.reserve(2)
        oid2 = self.reserve(3, '10002')
        self.db.submitting(oid2, bal('1.00'), ['history-A'])
        self.db.bind(oid2, 'vendor-C')
        self.db.observe(oid2, 'vendor-C', 'Cancelled')
        with self.assertRaises(Rejected):
            self.reserve(4, '10003')


class LimitsTest(unittest.TestCase):
    def test_legacy_defaults_and_existing_values(self):
        self.assertEqual(Limits.from_config({}), Limits(10, 1, 10, 20))
        self.assertEqual(Limits.from_config({'max_amount': 25}), Limits(25, 1, 10, 20))

    def test_switches_remove_only_the_configured_quota(self):
        for key, _, _ in FIELDS:
            with self.subTest(key=key):
                limits = Limits.from_config({f'{key}_enabled': False})
                self.assertIsNone(getattr(limits, key))
                for other, _, default in FIELDS:
                    if other != key:
                        self.assertEqual(getattr(limits, other), default)

    def test_invalid_values_rejected_even_when_switch_is_off(self):
        for key, label, _ in FIELDS:
            for value in (0, -1, -999, True, 1.5, '2', None, MAX_EXACT_INTEGER + 1):
                with self.subTest(key=key, value=value), self.assertRaisesRegex(LimitConfigError, label):
                    Limits.from_config({key: value, f'{key}_enabled': False})
            with self.assertRaisesRegex(LimitConfigError, label):
                Limits.from_config({f'{key}_enabled': 'false'})


class HistoryTest(unittest.TestCase):
    def test_other_credits_only_for_a_complete_window(self):
        baseline = ['old_success', 'older_cancelled']
        rows = [{'id':'this_order','status':'Success'}, {'id':'old_success','status':'Success'}]
        self.assertEqual(Platform.other_credits(rows, baseline, 'this_order'), {})
        other = {'id':'manual_order','status':'In progress','amount':'1.00'}
        rows.insert(0, other)
        with self.assertRaises(EvidenceError):
            Platform.other_credits(rows, baseline, 'this_order')
        other['status'] = 'Cancelled'
        self.assertEqual(Platform.other_credits(rows, baseline, 'this_order'), {})
        other['status'] = 'Success'
        self.assertEqual(Platform.other_credits(rows, baseline, 'this_order'), {'manual_order':'1.00'})
        for broken in (rows[:-1], rows + [rows[-1]], rows + [dict(other, id='unexpected')]):
            with self.assertRaises(EvidenceError):
                Platform.other_credits(broken, baseline, 'this_order')

    def test_single_new_row(self):
        new = {'id':'vendor-B', 'amount':'1.00', 'created':1000}
        rows = [new, {'id':'history-A'}]
        self.assertEqual(Platform.identify(rows, ['history-A','history-Z'], 1, 999), new)
        for batch in ([new], [new, new], [new, {'id':'history-A'}, {'id':'manual-X'}]):
            with self.assertRaises(EvidenceError):
                Platform.identify(batch, ['history-A'], 1, 999)
        for method in ('wechat', 'alipay', None, 'future-label'):
            with self.subTest(method=method):
                changed = dict(new, method=method, status='Success')
                self.assertEqual(Platform.order([changed], 'vendor-B', 1), changed)
                self.assertEqual(Platform.identify([changed, rows[1]], ['history-A'], 1, 999), changed)
        with self.assertRaises(EvidenceError):
            Platform.order([new, new], 'vendor-B', 1)
        with self.assertRaises(EvidenceError):
            Platform.order([new], 'vendor-C', 1)
        with self.assertRaises(EvidenceError):
            Platform.identify(rows, ['history-A'], 2, 999)

        for suspect in (None, 993, 1090, float('nan')):
            with self.assertRaises(EvidenceError):
                Platform.identify([dict(new, created=suspect), rows[1]], ['history-A'], 1, 999)


class ProviderTest(unittest.TestCase):
    def test_only_active_official_provider_can_supply_key(self):
        from types import SimpleNamespace as N
        entries = {
            'official': N(provider_config={'base_url':'https://api.deepseek.com/v1','api_key':'fixture-only'}),
            'other': N(provider_config={'base_url':'https://api.deepseek.com.example.org','api_key':'other-fixture'}),
            'impostor': N(provider_config={'base_url':'https://user@api.deepseek.com:444','api_key':'other-fixture'}),
        }
        manager = N(get_all_providers=lambda: entries, get_provider=entries.get)
        self.assertEqual(configured_key(manager, ''), 'fixture-only')
        for key in ('other', 'impostor', 'not-found'):
            with self.assertRaises(PlatformError):
                configured_key(manager, key)
        entries['another'] = entries['official']
        with self.assertRaises(PlatformError):
            configured_key(manager, '')
        self.assertEqual(configured_key(manager, 'official'), 'fixture-only')
