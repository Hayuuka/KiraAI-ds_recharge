import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from plugin.ledger import EvidenceError, Ledger, Rejected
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
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success', bal('3')), 'pending')
        with self.assertRaises(EvidenceError):
            self.db.observe(oid, 'vendor-B', 'Cancelled')
        self.assertEqual(self.db.observe(oid, 'vendor-B', 'Success', bal('1.90')), 'paid')
        self.assertEqual(json.loads(self.db.recent()[0]['after'])['topped_up_balance'], '1.90')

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


class HistoryTest(unittest.TestCase):
    def test_single_new_row(self):
        new = {'id':'vendor-B', 'amount':'1.00', 'wechat':True, 'created':1000}
        rows = [new, {'id':'history-A'}]
        self.assertEqual(Platform.identify(rows, ['history-A','history-Z'], 1, 999), new)
        for batch in ([new], [new, new], [new, {'id':'history-A'}, {'id':'manual-X'}]):
            with self.assertRaises(EvidenceError):
                Platform.identify(batch, ['history-A'], 1, 999)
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
