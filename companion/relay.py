"""Host-only Unix socket relay, forwarding a private request to the browser container."""
from __future__ import annotations

import asyncio
import json
import os
import stat
import sys
from pathlib import Path


async def main(root: Path, container: str):
    if not root.is_dir() or root.is_symlink() or root.stat().st_mode & 0o077:
        raise RuntimeError('unsafe socket directory')
    sock = root / 'browser.sock'
    if sock.exists():
        if not stat.S_ISSOCK(sock.lstat().st_mode):
            raise RuntimeError('unsafe socket target')
        try:
            _, old = await asyncio.open_unix_connection(sock)
        except ConnectionRefusedError:
            sock.unlink()
        else:
            old.close()
            raise RuntimeError('relay already listening')
    os.umask(0o077)
    lock = asyncio.Lock()

    async def handle(reader, writer):
        proc = None
        out = b'{"ok":false,"error":"browser_failed"}\n'
        try:
            line = await asyncio.wait_for(reader.readline(), 3)
            req = json.loads(line)
            if req.get('op') not in {'ready','history','prepare','submit'}:
                return
            if lock.locked():
                out = b'{"ok":false,"error":"platform_busy"}\n'
            else:
                async with lock:
                    proc = await asyncio.create_subprocess_exec(
                        'docker','exec','-i',container,'timeout','-k','2','71','python','-B','/srv/ds-recharge/browser_worker.py',
                        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
                    )
                    result, _ = await asyncio.wait_for(proc.communicate(line),73)
                    if proc.returncode == 0 and 0 < len(result) < 230*1024 and result.count(b'\n') == 1:
                        out = result
        except Exception:
            if proc and proc.returncode is None:
                proc.kill()
                await proc.wait()
        finally:
            try:
                writer.write(out)
                await writer.drain()
            except OSError:
                pass
            writer.close()

    server = await asyncio.start_unix_server(handle, path=sock, limit=4096)
    async with server:
        await server.serve_forever()


if __name__=='__main__':
    asyncio.run(main(Path(sys.argv[1]), sys.argv[2]))
