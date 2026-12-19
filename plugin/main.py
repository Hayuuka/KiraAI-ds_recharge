from __future__ import annotations

import asyncio
import base64
import fcntl
import json
import re
import time
from itertools import dropwhile, takewhile

from core.plugin import BasePlugin, Priority, logger, on
from core.chat.message_elements import At, Text

from .ledger import EvidenceError, Ledger, Rejected
from .limits import MAX_EXACT_INTEGER, LimitConfigError, Limits
from .platform_client import Platform, PlatformError, configured_key


STATES = {'pending':'核对中', 'paid':'已到账', 'failed':'失败', 'expired':'已过期', 'cancelled':'平台已关闭'}
PAYMENT_METHODS = {'wechat': '微信', 'alipay': '支付宝'}
HELP = '用法：/充值 1（正整数元）、/充值 状态、/充值 帮助，指令前可选 @机器人。二维码只私发，有效期 15 分钟；平台确认上一单结束后才可再发起。'
NO_CHAT = '未能私聊联系你，未创建支付单。请从本群点开机器人的临时私聊，发一句普通消息后再试。'


def ids(value):
    if not isinstance(value, list):
        return set()
    return {str(x) for x in value if re.fullmatch(r'[0-9]{5,15}', str(x))}


class DeepSeekRecharge(BasePlugin):
    async def initialize(self):
        self.worker = None
        self.flow = None
        self.owner = None
        self.ledger = None
        self.limits = None
        self.limit_error = None
        cfg = self.plugin_cfg
        self.groups = ids(cfg.get('allowed_groups'))
        self.blocked = ids(cfg.get('blocked_users'))
        self.admins = ids(cfg.get('admins'))
        self.adapter_name = str(cfg.get('qq_adapter', '')).strip()
        if cfg.get('enabled') is not True:
            return
        if not (self.groups and self.admins and self.adapter_name):
            logger.warning('[ds-recharge] Missing adapter, group allowlist or administrator; disabled')
            return
        root = self.ctx.get_plugin_data_dir()
        if not root:
            raise RuntimeError('missing plugin data directory')
        root.chmod(0o700)
        self.owner = (root / 'process.lock').open('a+b')
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.ledger = Ledger(root / 'orders.sqlite3')
            self.ledger.recover_preflight()
        except BaseException:
            self.owner.close()
            self.owner = None
            raise
        provider_id = str(cfg.get('deepseek_provider_id', '')).strip()
        self.platform = Platform(root / 'browser.sock', lambda: configured_key(self.ctx.provider_mgr, provider_id))
        try:
            self.limits = Limits.from_config(cfg)
        except LimitConfigError as exc:
            self.limit_error = f'充值限额配置错误：{exc}。暂不接受新单，已有订单继续对账。'
            logger.warning('[ds-recharge] ' + self.limit_error)
        self.poll_wakeup = asyncio.Event()
        self.worker = asyncio.create_task(self._poll())

    async def terminate(self):
        tasks = [t for t in (self.worker, self.flow) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.owner:
            self.owner.close()
            self.owner = None

    def _adapter(self):
        adapter = self.ctx.adapter_mgr.get_adapter(self.adapter_name)
        if not adapter or str(adapter.info.platform).lower() != 'qq':
            raise PlatformError('onebot_unavailable')
        return adapter

    async def _send(self, action, params, segments):
        try:
            async with asyncio.timeout(13):
                reply = await self._adapter().get_client().send_action(action, dict(params, message=segments), timeout=10)
            if not isinstance(reply, dict) or reply.get('status') != 'ok' or type(reply.get('retcode')) is not int or reply['retcode'] != 0:
                return None
            data = reply.get('data')
            return data.get('message_id') if isinstance(data, dict) else None
        except Exception:
            return None

    @staticmethod
    def _text(text):
        return {'type':'text','data':{'text':text}}

    async def _group(self, group, text):
        return await self._send('send_group_msg', {'group_id':int(group)}, [self._text(text)])

    async def _private(self, group, user, segments):
        return await self._send('send_private_msg', {'group_id':int(group),'user_id':int(user)}, segments)

    async def _private_target(self, group, user):
        # Try the verified group-temp route. Only consider ordinary private
        # delivery for an actual friend from the same connected QQ account.
        segments = [self._text('这是一条充值私聊预检，不包含支付码。')]
        temp = {'group_id':int(group), 'user_id':int(user)}
        if await self._send('send_private_msg', temp, segments) is not None:
            return temp
        try:
            async with asyncio.timeout(8):
                r = await self._adapter().get_client().send_action('get_friend_list', {}, timeout=6)
            if not isinstance(r, dict) or r.get('status') != 'ok' or r.get('retcode') != 0:
                return None
            friends = r.get('data')
            if not isinstance(friends, list) or not any(isinstance(x, dict) and str(x.get('user_id')) == user for x in friends):
                return None
        except Exception:
            return None
        direct = {'user_id':int(user)}
        return direct if await self._send('send_private_msg', direct, segments) is not None else None

    async def _alert(self, text):
        logger.warning('[ds-recharge] Administrator attention required: ' + text)
        for user in sorted(self.admins):
            await self._send('send_private_msg', {'user_id':int(user)}, [self._text('DeepSeek 充值：' + text)])

    @on.im_message(priority=Priority.HIGH)
    async def command(self, event):
        if str(event.adapter.platform).lower() != 'qq' or not event.is_group_message():
            return
        raw = event.raw_message or {}
        if raw.get('post_type') != 'message' or raw.get('message_type') != 'group':
            return
        # QQ represents @bot as a separate At segment, not part of Text.
        # Strip only a single leading mention of this bot. Mentions of
        # other users, @all, replies and attachments are not command syntax.
        chain = list(dropwhile(lambda item: isinstance(item, Text) and not item.text.strip(), event.message.chain))
        if chain and isinstance(chain[0], At) and chain[0].pid == str(raw.get('self_id')):
            chain = chain[1:]
        head = ''.join(item.text for item in takewhile(lambda item: isinstance(item, Text), chain))
        if not re.match(r'^\s*/充值(?:\s|$)', head):
            return
        if event.adapter.name != self.adapter_name or not self.ledger:
            return
        event.discard(force=True)
        event.stop()
        group = str(event.message.group.group_id)
        user = str(event.message.sender.user_id)
        if (not ids([group]) or not ids([user]) or user == str(raw.get('self_id'))
                or str(raw.get('group_id')) != group or str(raw.get('user_id')) != user):
            return
        if group not in self.groups:
            await self._group(group, '本群未获充值授权。')
            return
        if user in self.blocked:
            await self._group(group, '你的账号未获充值授权。')
            return
        if not all(isinstance(item, Text) for item in chain):
            await self._group(group, HELP)
            return
        parts = head.split()
        if len(parts) == 1 or parts[1:] == ['帮助']:
            help_text = f'{HELP} {self.limit_error or self._amount_rule()}'
            if user in self.admins:
                help_text += ' 管理员可用 /充值 账本（脱敏）；详细凭证在服务端账本。'
            await self._group(group, help_text)
            return
        if parts[1:] == ['状态']:
            o = self.ledger.recent_for(self.adapter_name, group, user)
            if o:
                detail = f"你的最近一单：{o['amount']} 元，{STATES[o['state']]}。"
                if o['state'] == 'pending':
                    if o['platform_status'] == 'Success':
                        detail += ' 平台已确认支付，余额证据仍在核对；请勿重复付款。'
                    else:
                        detail += ' 二维码有效期 15 分钟；等待平台确认后才可再发起。'
            else:
                detail = '在本群没有你的充值记录。'
            await self._group(group,detail)
            return
        if parts[1:] == ['账本']:
            if user not in self.admins:
                await self._group(group,'只有管理员可以查账。')
                return
            lines = [f"{r['id'][:8]} · {r['amount']} 元 · {STATES[r['state']]} · "
                     f"平台支付方式：{PAYMENT_METHODS.get(r['payment_method'], '未标明')}"
                     for r in self.ledger.recent()]
            result = await self._private(group, user, [self._text('\n'.join(lines) or '暂无记录。')])
            if result is None:
                await self._group(group,'无法私发脱敏账本，请建立临时私聊，或在服务器查账。')
            return
        limits = self.limits
        if limits is None:
            await self._group(group, self.limit_error)
            return
        amount = int(parts[1]) if len(parts) == 2 and re.fullmatch(r'[1-9][0-9]{0,15}', parts[1]) else 0
        if not 1 <= amount <= MAX_EXACT_INTEGER or (limits.max_amount is not None and amount > limits.max_amount):
            await self._group(group, f'{self._amount_rule()}{HELP}')
            return
        msg = str(raw.get('message_id',''))
        if not re.fullmatch(r'-?[0-9]{1,20}',msg):
            await self._group(group,'不能核验这条消息，请重新发送。')
            return
        try:
            oid = self.ledger.reserve(
                adapter=self.adapter_name, group=group, user=user, amount=amount,
                message=f'{self.adapter_name}:{group}:{msg}', user_count=limits.daily_user_count,
                user_amount=limits.daily_user_amount, group_amount=limits.daily_group_amount,
            )
        except Rejected as e:
            await self._group(group,str(e))
            return
        self.flow = asyncio.create_task(self._create(oid,group,user,amount))
        self.flow.add_done_callback(lambda _: self.poll_wakeup.set())

    def _amount_rule(self):
        cap = self.limits.max_amount
        if cap is None:
            return '金额须为可精确处理的正整数元；插件未设单笔上限，以平台实际接受为准。'
        return f'金额须是 1–{cap} 元的整数。'

    async def _create(self, oid, group, user, amount):
        submitted = False
        try:
            target = await self._private_target(group,user)
            if target is None:
                self.ledger.fail_preflight(oid,'private_preflight_failed')
                await self._group(group,NO_CHAT)
                return
            baseline = await self.platform.browser('prepare',amount=amount)
            known = [r['id'] for r in baseline]
            if len(known) != len(set(known)) or any(r['status'] not in {'Success','Cancelled','Failed'} for r in baseline):
                raise PlatformError('other_platform_order_or_unknown_state')
            before = await self.platform.balance()
            submitted_at = self.ledger.submitting(oid,before,known)
            submitted = True
            result = await self.platform.browser('submit',amount=amount)
            rows = await self.platform.browser('history')
            row = self.platform.identify(rows,known,amount,submitted_at)
            self.ledger.bind(oid,row['id'])
            if row['status'] != 'In progress':
                raise PlatformError('order_not_payable')
            qr = result.get('png')
            if not isinstance(qr,str) or len(qr)>180000 or not base64.b64decode(qr,validate=True).startswith(b'\x89PNG\r\n\x1a\n'):
                raise PlatformError('qr_unreadable')
            mid = await self._send('send_private_msg',target,[self._text(f'{amount} 元 DeepSeek 充值，二维码有效期 15 分钟。'),{'type':'image','data':{'file':'base64://'+qr}}])
            if mid is None:
                raise PlatformError('private_delivery_unconfirmed')
            self.ledger.note_delivery(oid,mid)
            await self._group(group,f'{amount} 元充值二维码已私发，有效期 15 分钟；平台确认结束前无法新建订单。')
        except asyncio.CancelledError:
            if not submitted:
                self.ledger.fail_preflight(oid,'stop_before_submit')
            raise
        except Exception as e:
            code = str(e) if isinstance(e, PlatformError) else 'internal_error'
            if not submitted:
                self.ledger.fail_preflight(oid,code)
            if code == 'login_required':
                await self._group(group,'DeepSeek 登录态失效，已通知管理员。')
            elif code == 'other_platform_order_or_unknown_state':
                await self._group(group, '平台有未确认的订单，本次没有新建支付单。')
            elif submitted:
                await self._group(group,'平台订单需要进一步核对。为避免重复下单，暂不接受新单。')
            else:
                await self._group(group,'暂时无法充值，未创建支付单。')
            await self._alert(f'{oid[:8]}：{code}。')
            if submitted:
                self.ledger.mark_alerted(oid)

    async def _poll(self):
        delay = 8
        while True:
            self.poll_wakeup.clear()
            try:
                order = self.ledger.active()
                if order and order['phase'] != 'preflight' and not (self.flow and not self.flow.done()):
                    status = await self._reconcile(order)
                    delay = 8 if status else min(max(delay * 2, 15), 60)
                    if status in {'paid', 'cancelled', 'failed'}:
                        continue
                else:
                    delay = 8
                    await self.poll_wakeup.wait()
                    continue
            except Exception as exc:
                logger.warning('[ds-recharge] Poll iteration failed: '+type(exc).__name__)
                delay = min(max(delay * 2, 15), 60)
            try:
                await asyncio.wait_for(self.poll_wakeup.wait(), timeout=delay)
            except TimeoutError:
                pass

    async def _reconcile(self, o):
        try:
            rows = await self.platform.browser('history')
            baseline = json.loads(o['history_before'])
            if o['phase']=='submitting':
                try:
                    row = self.platform.identify(rows, baseline, o['amount'], o['expires']-900)
                except EvidenceError as exc:
                    raise PlatformError('submit_outcome_unbound') from exc
                self.ledger.bind(o['id'], row['id'])
                o['platform_id'] = row['id']
            else:
                row = self.platform.order(rows, o['platform_id'], o['amount'])
            status = row['status']
            method = row.get('method')
            after = None
            credits = None
            if status == 'Success':
                # Store payment evidence even if the balance endpoint is temporarily unavailable.
                self.ledger.observe(o['id'], o['platform_id'], status, method=method)
                after = await self.platform.balance()
                # Re-read history after sampling the balance so newly posted
                # invoices cannot silently be counted towards our own credit.
                rows = await self.platform.browser('history')
                row = self.platform.order(rows, o['platform_id'], o['amount'])
                if row['status'] != 'Success':
                    raise EvidenceError('contradictory_platform_state')
                method = row.get('method')
                credits = self.platform.other_credits(rows, baseline, o['platform_id'])
            state = self.ledger.observe(o['id'], o['platform_id'], status, after, method=method, other_credits=credits)
            if state == 'paid':
                await self._group(o['group_id'], f"{o['amount']} 元充值已到账。")
            elif state in {'cancelled', 'failed'}:
                await self._group(o['group_id'], f"{o['amount']} 元充值未到账，平台已结束该单。")
            elif status == 'Success' and time.time() - o['created'] >= 120:
                raise PlatformError('balance_evidence_insufficient')
            elif time.time() > (o['expires'] or o['created'] + 900) + 120:
                raise PlatformError('terminal_evidence_delayed')
            return state
        except Exception as exc:
            reason = str(exc) if isinstance(exc, (PlatformError, EvidenceError)) else 'reconciliation_unavailable'
            if (not o['alerted'] or time.time()-o['alerted']>=900) and (reason in {'login_required', 'submit_outcome_unbound'} or time.time()-o['created']>=120):
                if reason == 'login_required' and not o['alerted']:
                    await self._group(o['group_id'], 'DeepSeek 登录态失效，本单继续锁定，已通知管理员。')
                await self._alert(f"{o['id'][:8]}：{reason}；继续锁定，需核对平台记录。")
                self.ledger.mark_alerted(o['id'])
            return None
