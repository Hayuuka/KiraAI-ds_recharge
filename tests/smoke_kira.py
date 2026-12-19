"""Run inside KiraAI with this checkout on PYTHONPATH; no network or real orders."""
import asyncio
import json
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace as N

from core.chat.message_elements import At, Text
from core.config.config_field import build_fields
from plugin.main import DeepSeekRecharge, Platform


class Event:
    adapter = N(platform='qq', name='onebot')
    stopped = False

    def __init__(self, text, number, user='80001'):
        self.message = N(chain=[Text(text)] if isinstance(text, str) else text, group=N(group_id='70001'), sender=N(user_id=user))
        self.raw_message = dict(post_type='message', message_type='group', self_id='90001', message_id=number, group_id=70001, user_id=int(user))

    def is_group_message(self):
        return True

    def discard(self, force):
        assert force

    def stop(self):
        self.stopped = True


class SimulatedOneBot:
    refuse = True

    def __init__(self):
        self.out = []

    async def send_action(self, action, params, timeout=10):
        self.out.append((action, params))
        if action == 'get_friend_list':
            return {'status': 'ok', 'retcode': 0, 'data': []}
        if action == 'send_private_msg' and self.refuse:
            return {'status': 'failed', 'retcode': 100}
        return {'status': 'ok', 'retcode': 0, 'data': {'message_id': len(self.out)}}


class SimulatedPlatform:
    identify = staticmethod(Platform.identify)
    order = staticmethod(Platform.order)
    other_credits = staticmethod(Platform.other_credits)

    def __init__(self):
        self.ops = []
        self.paid = False

    async def balance(self):
        return {'total_balance': '2.90' if self.paid else '1', 'granted_balance': '0', 'topped_up_balance': '2.90' if self.paid else '1'}

    async def browser(self, op, **kwargs):
        self.ops.append(op)
        if op == 'prepare':
            return [{'id': 'older_000', 'status': 'Cancelled'}]
        if op == 'submit':
            return {'png': 'iVBORw0KGgo='}
        if op == 'history':
            prior = [{'id': 'manual_001', 'status': 'Success', 'amount': '1'}] if self.paid else []
            return prior + [{'id': 'order_001', 'status': 'Success' if self.paid else 'In progress', 'amount': '1.00', 'method': 'alipay' if self.paid else None, 'created': time.time()}, {'id': 'older_000', 'status': 'Cancelled'}]
        raise AssertionError('unexpected operation')


async def run():
    with tempfile.TemporaryDirectory() as d:
        client = SimulatedOneBot()
        platform = SimulatedPlatform()
        adapter = N(info=N(platform='qq'), get_client=lambda: client)
        ctx = N(get_plugin_data_dir=lambda: Path(d), adapter_mgr=N(get_adapter=lambda _: adapter))
        plugin = DeepSeekRecharge(ctx, dict(enabled=True, allowed_groups=['70001'], admins=['50001'], qq_adapter='onebot'))
        await plugin.initialize()
        plugin.platform = platform
        try:
            for i, peer in enumerate(('80002', 'all'), 90):
                unrelated = Event([At(peer), Text(' /充值 1')], i)
                await plugin.command(unrelated)
                assert not unrelated.stopped and not platform.ops and not plugin.ledger.active()
            mention_status = Event([Text(' '), At('90001'), Text(' /充'), Text('值 状态')], 92)
            await plugin.command(mention_status)
            assert mention_status.stopped and not platform.ops and not plugin.ledger.active()
            assert client.out[-1][0] == 'send_group_msg'
            assert '没有你的充值记录' in client.out[-1][1]['message'][0]['data']['text']
            print('APP_BOT_MENTION_STATUS_INTERCEPTED_WITHOUT_SUBMIT', flush=True)
            first = Event('/充值 1', 101)
            await plugin.command(first)
            await plugin.flow
            assert first.stopped and not platform.ops and not plugin.ledger.active()
            print('APP_PRIVATE_FAILURE_NO_SUBMIT', flush=True)
            client.refuse = False
            first = Event([At('90001'), Text(' /充值 1')], 102)
            await plugin.command(first)
            second = Event('/充值 1', 103, user='80002')
            await plugin.command(second)
            await plugin.flow
            assert first.stopped and second.stopped and platform.ops == ['prepare', 'submit', 'history']
            assert plugin.ledger.active()['phase'] == 'tracking'
            pictures = [(a, p) for a, p in client.out if any(s['type'] == 'image' for s in p.get('message', []))]
            assert len(pictures) == 1 and pictures[0][0] == 'send_private_msg'
            assert pictures[0][1]['user_id'] == 80001 and pictures[0][1]['group_id'] == 70001
            print('APP_SINGLE_SUBMIT_AND_IMAGE_PRIVATE_ONLY', flush=True)
            platform.paid = True
            async with asyncio.timeout(11):
                while plugin.ledger.active():
                    await asyncio.sleep(.02)
            row = plugin.ledger.recent()[0]
            assert row['state'] == 'paid' and row['payment_method'] == 'alipay'
            assert json.loads(row['balance_other_credits']) == {'manual_001': '1'}
            print('APP_WAKEUP_POLL_AND_CROSS_WALLET_RECONCILIATION', flush=True)
        finally:
            await plugin.terminate()


async def test_invalid_quota_and_larger_command():
    schema = json.loads((Path(__file__).parents[1] / 'plugin' / 'schema.json').read_bytes())
    fields = {f.key: f for f in build_fields(schema)}
    for key in ('max_amount', 'daily_user_count', 'daily_user_amount', 'daily_group_amount'):
        assert fields[key + '_enabled'].default is True
    with tempfile.TemporaryDirectory() as d:
        client = SimulatedOneBot()
        adapter = N(info=N(platform='qq'), get_client=lambda: client)
        ctx = N(get_plugin_data_dir=lambda: Path(d), adapter_mgr=N(get_adapter=lambda _: adapter))
        cfg = dict(enabled=True, allowed_groups=['70001'], admins=['50001'], qq_adapter='onebot',
                   max_amount=25, daily_user_amount_enabled=False, daily_group_amount_enabled=False)
        bad = DeepSeekRecharge(ctx, dict(cfg, daily_group_amount=0))
        await bad.initialize()
        try:
            assert bad.worker is not None and not bad.worker.done()
            event = Event('/充值 25', 500)
            await bad.command(event)
            assert event.stopped and bad.flow is None and not bad.ledger.recent()
            assert len(client.out) == 1 and '全群每日建单金额' in client.out[-1][1]['message'][0]['data']['text']
            status = Event('/充值 状态', 501)
            await bad.command(status)
            assert status.stopped and '没有你的充值记录' in client.out[-1][1]['message'][0]['data']['text']
            print('APP_INVALID_CONFIG_REJECTS_BEFORE_PREFLIGHT_AND_POLL_REMAINS_LIVE', flush=True)
        finally:
            await bad.terminate()
        large = DeepSeekRecharge(ctx, cfg)
        await large.initialize()
        try:
            await large.command(Event('/充值 26', 502))
            assert not large.ledger.recent() and large.flow is None
            await large.command(Event('/充值 25', 503))
            assert large.flow is not None
            await large.flow  # Private preflight is refused; no browser traffic.
            assert large.ledger.recent()[0]['amount'] == 25
            assert not large.ledger.active()
            print('APP_CONFIGURABLE_CAP_ACCEPTS_25_REJECTS_26_WITHOUT_PLATFORM_ORDER', flush=True)
        finally:
            await large.terminate()


async def main():
    await run()
    await test_invalid_quota_and_larger_command()


if __name__ == '__main__':
    asyncio.run(main())
