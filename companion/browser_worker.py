"""Private browser-side worker. No credential or QR content is printed to logs."""
from __future__ import annotations

import asyncio
import base64
import inspect
import json
import re
import sys
import urllib.request
from contextlib import asynccontextmanager
from decimal import Decimal
from io import BytesIO

import websockets

ORIGIN = 'https://platform.deepseek.com'
HISTORY = ORIGIN + '/transactions'
TOPUP = ORIGIN + '/top_up'
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
MAX_EXACT_INTEGER = 2**53 - 1  # Same transport range as plugin/limits.py.


class BrowserError(Exception):
    pass


def local_json(path, method='GET'):
    with OPENER.open(urllib.request.Request('http://127.0.0.1:9222' + path, method=method), timeout=5) as response:
        return json.load(response)


@asynccontextmanager
async def page(url, fresh=False, cache_assets=False):
    pages = [p for p in await asyncio.to_thread(local_json, '/json/list') if p.get('type') == 'page']
    exact = [p for p in pages if p.get('url') == url]
    if len(exact) > 1:
        raise BrowserError('platform_busy')
    tab = exact[0] if exact else await asyncio.to_thread(local_json, '/json/new?' + url, 'PUT')
    # Never connect to a debugger URL on any other address.
    debugger = tab['webSocketDebuggerUrl']
    if not re.fullmatch(r'ws://127\.0\.0\.1:9222/devtools/page/[0-9A-Fa-f]+', debugger):
        raise BrowserError('browser_failed')
    kw = {'proxy': None} if 'proxy' in inspect.signature(websockets.connect).parameters else {}
    async with websockets.connect(debugger, open_timeout=4, close_timeout=1, max_size=512*1024, **kw) as ws:
        seq = 0
        async def call(method, params):
            nonlocal seq
            seq += 1
            await ws.send(json.dumps(dict(id=seq, method=method, params=params)))
            async with asyncio.timeout(7):
                while True:
                    reply = json.loads(await ws.recv())
                    if reply.get('id') == seq:
                        if 'error' in reply:
                            raise BrowserError('browser_failed')
                        return reply.get('result', {})
        if fresh and exact:
            before = await evaluate(call, 'performance.timeOrigin')
            await call('Page.reload', {'ignoreCache': not cache_assets})
            for _ in range(20):
                after = await evaluate(call, 'performance.timeOrigin')
                if isinstance(after, (float, int)) and after != before:
                    break
                await asyncio.sleep(.5)
            else:
                raise BrowserError('history_unavailable')
        yield call


async def evaluate(call, expression):
    r = await call('Runtime.evaluate', {'expression': expression, 'returnByValue': True})
    return r.get('result', {}).get('value')


async def wait_for(call, expression, *, attempts=26):
    for _ in range(attempts):
        r = await evaluate(call, expression)
        if isinstance(r, dict) and r.get('login'):
            raise BrowserError('login_required')
        if r is not None:
            return r
        await asyncio.sleep(1)
    raise BrowserError('history_unavailable')


LOGIN = r'''const login=()=>/sign[_-]?in|login/i.test(location.pathname)||!!document.querySelector('input[type=password]') || [...document.querySelectorAll('input')].some(e=>/one-time-code/.test(e.autocomplete));'''
HISTORY_JS = r'''(()=>{LOGIN
if(login())return {login:true};if(location.href!==ORIGIN_URL||document.readyState!=='complete')return null;
const tables=[...document.querySelectorAll('table')].filter(e=>e.getClientRects().length);
if(tables.length!==1)return null;
const t=tables[0];const headers=[...t.querySelectorAll('thead th')].map(e=>e.innerText.trim().toLowerCase());
if(headers[1]!=='status'||headers[2]!=='amount'||headers[3]!=='payment method'||headers[4]!=='created')return null;
const rows=[...t.querySelectorAll('tbody tr')];
const out=[];
for(const r of rows){const [id,status,amount,method,created]=r.cells;if(!created)continue;
const a=amount.innerText.trim();const m=a.match(/^(?:(?:CNY|RMB|[\u00a5\uffe5])\s*)?\+?(\d+(?:\.\d{1,2})?)(?:\s*(?:CNY|RMB|\u5143))?$/i);
const key=id.innerText.trim().replace(/\s+/g,'');
if(!/^[A-Za-z0-9_-]{6,128}$/.test(key)||!m)return null;
const dt=created.innerText.trim();const at=/^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$/.test(dt)?Date.parse(dt.replace(' ','T'))/1000:null;
const labels=[method.innerText,...[...method.querySelectorAll('img[alt]')].map(img=>img.alt)].join(' ');
const wx=/wechat|weixin|\u5fae\u4fe1/i.test(labels), ali=/alipay|\u652f\u4ed8\u5b9d/i.test(labels);
out.push({id:key,status:status.innerText.trim(),amount:m[1],created:at,method:wx===ali?null:(wx?'wechat':'alipay')});}
if(!out.length&&!/no data|no transactions|no records/i.test(t.innerText))return null;
return out;})()'''.replace('LOGIN', LOGIN).replace('ORIGIN_URL', json.dumps(HISTORY))


# Permit reuse of static assets only when this freshly loaded document itself
# received a full successful, same-origin transaction API response from the network.
# If that signal changes or is missing, use the cache-bypassing full page fallback.
FAST_HISTORY_JS = HISTORY_JS.replace("document.readyState!=='complete'", "document.readyState==='loading'").replace(
    'const tables=',
    "const fresh=performance.getEntriesByType('resource').some(e=>{const u=new URL(e.name);"
    "return u.origin===location.origin&&u.pathname==='/auth-api/v0/users/get_all_invoice'"
    "&&e.responseStatus===200&&e.encodedBodySize>0&&e.transferSize>e.encodedBodySize;});"
    "if(!fresh)return null;const tables=", 1,
)


async def read_history(*, fast):
    async with page(HISTORY, fresh=True, cache_assets=fast) as call:
        prev = None
        repeats = 0
        for _ in range(32):
            rows = await evaluate(call, FAST_HISTORY_JS if fast else HISTORY_JS)
            if isinstance(rows, dict) and rows.get('login'):
                raise BrowserError('login_required')
            if isinstance(rows, list) and (rows or not fast):
                repeats = repeats + 1 if rows == prev else 1
                if repeats >= (2 if rows else 5):
                    return rows
            else:
                repeats = 0
            prev = rows
            await asyncio.sleep(.35 if fast else 1)
    raise BrowserError('history_unavailable')


async def history():
    try:
        async with asyncio.timeout(8):
            return await read_history(fast=True)
    except BrowserError as exc:
        if str(exc) == 'login_required':
            raise
    except (TimeoutError, OSError):
        pass
    return await read_history(fast=False)


GUARD = (LOGIN + 'if(login())return {login:true};if(location.href!==' + json.dumps(TOPUP) + ')return null;')
VISIBLE = 'const v=e=>e.getClientRects().length>0&&!e.disabled;'
CUSTOM = r'''const custom=[...document.querySelectorAll('input[type=radio]')].filter(e=>v(e)&&[...e.labels].some(l=>/^custom$/i.test(l.textContent.trim())));'''
FIELD = "const inputs=[...document.querySelectorAll('input[type=text]')].filter(v);"
WECHAT = "const methods=[...document.querySelectorAll('input[type=radio]')].filter(e=>v(e)&&/^wechat$/i.test(e.value));"
BUTTON = "const go=[...document.querySelectorAll('div[role=button].ds-button')].filter(e=>v(e)&&e.innerText.trim()==='Next step'&&e.getAttribute('aria-disabled')!=='true');"


def script(body):
    return '(()=>{' + GUARD + VISIBLE + body + '})()'


async def prepare(amount):
    async with page(TOPUP, fresh=True) as call:
        j = script(CUSTOM + 'if(custom.length!==1)return null;if(!custom[0].checked)custom[0].click();return true;')
        await wait_for(call, j)
        j = script(FIELD + 'if(inputs.length!==1)return null;inputs[0].focus();inputs[0].select();return true;')
        await wait_for(call, j)
        await call('Input.insertText', {'text': str(amount)})
        j = script(FIELD + WECHAT + f"if(inputs.length!==1||inputs[0].value!=={json.dumps(str(amount))}||methods.length!==1)return null;inputs[0].blur();if(!methods[0].checked)methods[0].click();return methods[0].checked;")
        await wait_for(call, j, attempts=4)
        if await evaluate(call, script(BUTTON + 'return go.length===1;')) is not True:
            raise BrowserError('controls_changed')
    return await history()


def checked_png(encoded):
    if not isinstance(encoded, str) or not encoded.startswith('data:image/png;base64,'):
        raise BrowserError('qr_unreadable')
    from PIL import Image, ImageOps
    import zxingcpp

    raw = base64.b64decode(encoded.split(',', 1)[1], validate=True)
    if not 10 < len(raw) < 100_000:
        raise BrowserError('qr_unreadable')
    with Image.open(BytesIO(raw)) as img:
        if img.format != 'PNG' or img.size != (320, 320):
            raise BrowserError('qr_unreadable')
        canvas = Image.new('RGB', img.size, 'white')
        rgba = img.convert('RGBA')
        canvas.paste(rgba, mask=rgba.getchannel('A'))
    image = ImageOps.expand(canvas, border=24, fill='white')
    decoded = zxingcpp.read_barcodes(image, formats=zxingcpp.BarcodeFormat.QRCode)
    if len(decoded) != 1 or not decoded[0].valid or not decoded[0].bytes:
        raise BrowserError('qr_unreadable')
    out = BytesIO()
    image.save(out, format='PNG', optimize=True)
    return base64.b64encode(out.getvalue()).decode('ascii')


async def submit(amount):
    # Do not recreate/reload the prepared tab here. Never retry this operation.
    pages = await asyncio.to_thread(local_json, '/json/list')
    if sum(p.get('type') == 'page' and p.get('url') == TOPUP for p in pages) != 1:
        raise BrowserError('controls_changed')
    async with page(TOPUP) as call:
        j = script(CUSTOM + FIELD + WECHAT + BUTTON + f'''if(custom.length!==1||!custom[0].checked||inputs.length!==1||inputs[0].value!=={json.dumps(str(amount))}||methods.length!==1||!methods[0].checked||go.length!==1||[...document.querySelectorAll('canvas,[role=dialog]')].some(v))return false;go[0].click();return true;''')
        if await evaluate(call, j) is not True:
            raise BrowserError('controls_changed')
        j = script(r'''const a=[...document.querySelectorAll('[role=dialog] canvas,[aria-modal=true] canvas')].filter(v);const b=[...document.querySelectorAll('[role=dialog],[aria-modal=true]')].filter(v).map(e=>e.innerText).join(' ');if(a.length!==1||!(/15\s*(?:minutes?|\u5206\u949f)/i.test(b)))return null;return a[0].toDataURL('image/png');''')
        try:
            return {'png': checked_png(await wait_for(call,j,attempts=12))}
        except Exception:
            # The click may have created the order even if no usable image was obtained.
            return {'png': None}


async def run(request):
    op = request.get('op')
    if op == 'history':
        return await history()
    if op == 'ready':
        import PIL, zxingcpp  # noqa: F401
        return {'ready': True}
    amount = request.get('amount')
    if op not in {'prepare','submit'} or type(amount) is not int or not 1 <= amount <= MAX_EXACT_INTEGER:
        raise BrowserError('bad_request')
    if op == 'prepare':
        import PIL, zxingcpp  # noqa: F401
        return await prepare(amount)
    return await submit(amount)


def main():
    try:
        request = json.loads(sys.stdin.buffer.readline(4096))
        data = asyncio.run(asyncio.wait_for(run(request), 69))
        response = {'ok': True, 'data': data}
    except Exception as e:
        response = {'ok': False, 'error': str(e) if isinstance(e, BrowserError) else 'browser_failed'}
    # This is the private RPC response, never a terminal/audit log.
    sys.stdout.write(json.dumps(response, ensure_ascii=True) + '\n')


if __name__ == '__main__':
    main()
