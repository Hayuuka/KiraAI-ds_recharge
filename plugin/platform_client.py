from __future__ import annotations

import asyncio
import json
import math
import re
from pathlib import Path
from decimal import Decimal
from urllib.parse import urlsplit


from .ledger import EvidenceError, money_snapshot


class PlatformError(Exception):
    pass


def configured_key(manager, provider_id):
    """Return only the credential for an unambiguous official DeepSeek endpoint."""
    providers = manager.get_all_providers()
    candidates = []
    for pid in providers:
        if provider_id and pid != provider_id:
            continue
        provider = manager.get_provider(pid)
        cfg = getattr(provider, 'provider_config', None)
        if not isinstance(cfg, dict):
            continue
        try:
            endpoint = urlsplit(str(cfg.get('base_url', '')))
            official = (
                endpoint.scheme == 'https' and endpoint.hostname == 'api.deepseek.com'
                and endpoint.port in (None, 443) and endpoint.username is None
                and endpoint.password is None and not endpoint.query and not endpoint.fragment
            )
        except ValueError:
            continue
        if official:
            candidates.append(cfg)
    if len(candidates) != 1:
        raise PlatformError('balance_provider_missing_or_ambiguous')
    key = candidates[0].get('api_key')
    if not isinstance(key, str) or not re.fullmatch(r'[!-~]{1,512}', key.strip()):
        raise PlatformError('balance_key_missing')
    return key.strip()


class Platform:
    def __init__(self, socket: Path, key_source):
        self.socket = socket
        self.key_source = key_source

    async def browser(self, op, **args):
        writer = None
        try:
            async with asyncio.timeout(75):
                reader, writer = await asyncio.open_unix_connection(self.socket, limit=256*1024)
                writer.write(json.dumps({'op': op, **args}).encode() + b'\n')
                await writer.drain()
                data = json.loads(await reader.readline())
        except (OSError, TimeoutError, ValueError) as exc:
            raise PlatformError('browser_unavailable') from exc
        finally:
            if writer:
                writer.close()
        if not isinstance(data, dict) or data.get('ok') is not True:
            code = data.get('error') if isinstance(data, dict) else None
            raise PlatformError(code if code in {'login_required','history_unavailable','order_ambiguous','qr_unreadable','controls_changed','platform_busy'} else 'browser_failed')
        return data['data']

    async def balance(self):
        import aiohttp

        try:
            key = self.key_source()
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                async with session.get('https://api.deepseek.com/user/balance', headers={'Authorization': 'Bearer ' + key}, allow_redirects=False) as resp:
                    if resp.status != 200:
                        raise PlatformError('balance_http_error')
                    data = await resp.json()
            rows = [r for r in data['balance_infos'] if r['currency'] == 'CNY']
            if len(rows) != 1:
                raise PlatformError('balance_currency_unknown')
            return money_snapshot(rows[0])
        except (OSError, ValueError, KeyError, TypeError, aiohttp.ClientError, TimeoutError, EvidenceError) as exc:
            raise PlatformError('balance_unavailable') from exc

    @staticmethod
    def order(rows, platform_id, amount):
        candidates = [r for r in rows if r['id'] == platform_id]
        if len(candidates) != 1:
            raise EvidenceError('order_missing')
        row = candidates[0]
        # Platform payment labels can change after a cross-wallet payment.
        # They are not identity or amount evidence, even before binding.
        if Decimal(row['amount']) != amount:
            raise EvidenceError('order_metadata_mismatch')
        return row

    @staticmethod
    def isolated_balance_window(rows, baseline, platform_id):
        """An unrelated new paid invoice makes a shared balance delta ambiguous."""
        if not isinstance(baseline, list) or not all(isinstance(oid, str) for oid in baseline):
            raise EvidenceError('invalid_order_baseline')
        known = set(baseline)
        return not any(row['status'] == 'Success' and row['id'] != platform_id and row['id'] not in known
                       for row in rows)

    @staticmethod
    def identify(rows, previous_ids, amount, submitted_at):
        current_ids = [row['id'] for row in rows]
        if len(set(current_ids)) != len(current_ids):
            raise EvidenceError('duplicate_order_ids')
        # A paginated refresh can evict an old tail row, but the old head must
        # remain the first older row, directly following the single new row.
        if previous_ids and current_ids[1:2] != previous_ids[:1]:
            raise EvidenceError('baseline_not_matched')
        new_ids = [oid for oid in current_ids if oid not in previous_ids]
        if len(new_ids) != 1 or new_ids[0] != current_ids[0]:
            raise EvidenceError('order_ambiguous')
        row = Platform.order(rows, new_ids[0], amount)
        created = row.get('created')
        if type(created) not in {int, float} or not math.isfinite(created) or not submitted_at - 5 <= created <= submitted_at + 90:
            raise EvidenceError('order_outside_submit_window')
        return row
