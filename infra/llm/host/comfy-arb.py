#!/usr/bin/env python3
"""comfy-arb — window arbiter in front of ComfyUI.

Open WebUI drives ComfyUI's native API: it opens /ws?clientId=, POSTs /prompt,
waits for the executing event, then reads /history and /view. So the window has
to be opened by something in the request path, and that something must proxy
WebSocket as well as HTTP.

  POST /prompt   -> if llama.cpp is up: wait for IDLE_SECONDS of idleness, stop
                    the unit, wait for VRAM to fall, then forward. A watchdog
                    restores llama once ComfyUI's queue has been empty for
                    QUEUE_QUIET seconds.
  everything else (including /ws) -> passthrough, no window.

The flock is shared with /usr/local/bin/comfy-window, so a manual window and a
UI-triggered one cannot overlap. Startup recovery and the unit's ExecStopPost
put llama back if the arbiter dies mid-window.
"""
import asyncio
import fcntl
import json
import os
import subprocess
import time

from aiohttp import ClientSession, ClientTimeout, WSMsgType, web

COMFY = os.environ.get("COMFY_UPSTREAM", "http://127.0.0.1:8189")
LLAMA_URL = os.environ.get("LLAMA_URL", "http://192.168.12.243:8000")
LLAMA_UNIT = os.environ.get("LLAMA_UNIT", "llama-local.service")
COMFY_UNIT = os.environ.get("COMFY_UNIT", "comfyui.service")
IDLE_SECONDS = int(os.environ.get("IDLE_SECONDS", "30"))
DRAIN_TIMEOUT = int(os.environ.get("DRAIN_TIMEOUT", "600"))
VRAM_FREE_MIB = int(os.environ.get("VRAM_FREE_MIB", "800"))
QUEUE_QUIET = int(os.environ.get("QUEUE_QUIET_SECONDS", "20"))
RESTORE_TIMEOUT = int(os.environ.get("RESTORE_TIMEOUT", "180"))
LOCK_PATH = os.environ.get("LOCK", "/run/comfy-window.lock")
LISTEN_HOST = os.environ.get("LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "8188"))

window_guard = asyncio.Lock()
lock_handle = None
watchdog_task = None
_session = None


def log(msg):
    print(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + " comfy-arb: " + str(msg), flush=True)


def run(cmd, timeout=30):
    try:
        return subprocess.run(cmd, capture_output=True, timeout=timeout)
    except Exception as exc:
        log("WARN: %s failed: %s" % (" ".join(cmd), exc))
        return None


def vram_used():
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"],
            timeout=10).decode()
        return int(out.split()[0])
    except Exception:
        return -1


def llama_active():
    r = run(["systemctl", "is-active", "--quiet", LLAMA_UNIT])
    return bool(r) and r.returncode == 0


async def get_json(url, timeout=5):
    try:
        async with _session.get(url, timeout=ClientTimeout(total=timeout)) as r:
            return await r.json(content_type=None)
    except Exception:
        return None


async def llama_busy():
    slots = await get_json(LLAMA_URL + "/slots", 3)
    if not slots:
        return False
    return any(s.get("is_processing") for s in slots if isinstance(s, dict))


async def queue_depth():
    q = await get_json(COMFY + "/queue", 5)
    if q is None:
        return -1
    return len(q.get("queue_running", [])) + len(q.get("queue_pending", []))


async def wait_idle():
    deadline = time.time() + DRAIN_TIMEOUT
    idle_since = None
    while time.time() < deadline:
        if await llama_busy():
            idle_since = None
        else:
            idle_since = idle_since or time.time()
            if time.time() - idle_since >= IDLE_SECONDS:
                return True
        await asyncio.sleep(5)
    return False


async def wait_vram_below(target, seconds=90):
    deadline = time.time() + seconds
    while time.time() < deadline:
        used = vram_used()
        if 0 <= used < target:
            return True
        await asyncio.sleep(2)
    return False


async def start_llama():
    log("starting %s" % LLAMA_UNIT)
    run(["systemctl", "start", LLAMA_UNIT], timeout=60)
    deadline = time.time() + RESTORE_TIMEOUT
    while time.time() < deadline:
        try:
            async with _session.get(LLAMA_URL + "/health", timeout=ClientTimeout(total=3)) as r:
                if r.status == 200:
                    props = await get_json(LLAMA_URL + "/props", 3) or {}
                    nctx = props.get("default_generation_settings", {}).get("n_ctx")
                    log("llama healthy (n_ctx=%s)" % nctx)
                    return True
        except Exception:
            pass
        await asyncio.sleep(3)
    log("ERROR: %s not healthy within %ss" % (LLAMA_UNIT, RESTORE_TIMEOUT))
    return False


def acquire_lock():
    global lock_handle
    try:
        fh = open(LOCK_PATH, "a+")
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fh.seek(0)
        fh.truncate()
        fh.write(str(os.getpid()) + "\n")
        fh.flush()
        lock_handle = fh
        return True
    except (BlockingIOError, OSError):
        return False


def release_lock():
    global lock_handle
    if lock_handle is not None:
        try:
            fcntl.flock(lock_handle, fcntl.LOCK_UN)
            lock_handle.close()
        except Exception:
            pass
        lock_handle = None


async def open_window():
    """Returns 'opened' | 'already-open' | 'llama-busy' | 'vram-held'."""
    if not llama_active():
        return "already-open"
    if not await wait_idle():
        return "llama-busy"
    log("llama idle %ss — stopping %s" % (IDLE_SECONDS, LLAMA_UNIT))
    run(["systemctl", "stop", LLAMA_UNIT], timeout=60)
    if not await wait_vram_below(VRAM_FREE_MIB):
        log("ERROR: VRAM %s MiB after stop; restoring" % vram_used())
        await start_llama()
        return "vram-held"
    log("card released: %s MiB in use" % vram_used())
    return "opened"


async def close_window():
    try:
        async with _session.post(COMFY + "/free",
                                 json={"unload_models": True, "free_memory": True},
                                 timeout=ClientTimeout(total=30)) as r:
            await r.read()
    except Exception as exc:
        log("WARN: /free failed: %s" % exc)
    if not await wait_vram_below(VRAM_FREE_MIB):
        log("VRAM %s MiB after /free — restarting %s" % (vram_used(), COMFY_UNIT))
        run(["systemctl", "restart", COMFY_UNIT], timeout=120)
        await wait_vram_below(VRAM_FREE_MIB, 150)
    await start_llama()
    release_lock()


async def _watchdog():
    global watchdog_task
    quiet_since = None
    try:
        while True:
            depth = await queue_depth()
            if depth < 0:
                log("ComfyUI unreachable during window — restoring")
                break
            if depth == 0:
                quiet_since = quiet_since or time.time()
                if time.time() - quiet_since >= QUEUE_QUIET:
                    log("queue empty %ss — closing window" % QUEUE_QUIET)
                    break
            else:
                quiet_since = None
            await asyncio.sleep(3)
    finally:
        async with window_guard:
            await close_window()
            watchdog_task = None


def ensure_watchdog():
    global watchdog_task
    if watchdog_task is None or watchdog_task.done():
        watchdog_task = asyncio.ensure_future(_watchdog())


async def proxy_http(request):
    if request.method == "POST" and request.path.rstrip("/") == "/prompt":
        async with window_guard:
            if llama_active():
                if acquire_lock():
                    reason = await open_window()
                    log("window %s" % reason)
                    if reason in ("llama-busy", "vram-held"):
                        release_lock()
                        return web.json_response(
                            {"error": {"type": "arbiter_busy",
                                       "message": "local LLM is busy; window not opened",
                                       "details": reason}}, status=503)
                else:
                    log("window owned by another job — forwarding anyway")
            else:
                log("window already open — queueing behind it")
        ensure_watchdog()

    url = COMFY + request.path_qs
    body = await request.read() if request.can_read_body else None
    headers = {k: v for k, v in request.headers.items()
               if k.lower() not in ("host", "content-length", "connection")}
    async with _session.request(request.method, url, data=body, headers=headers,
                                timeout=ClientTimeout(total=600)) as upstream:
        resp = web.StreamResponse(status=upstream.status)
        for key in ("Content-Type", "Content-Length", "Cache-Control", "Content-Disposition"):
            if upstream.headers.get(key):
                resp.headers[key] = upstream.headers[key]
        await resp.prepare(request)
        async for chunk in upstream.content.iter_chunked(65536):
            await resp.write(chunk)
        await resp.write_eof()
        return resp


async def proxy_ws(request):
    """Relay /ws. Open WebUI closes its side as soon as it sees the executing
    completion event, while ComfyUI still has progress frames in flight; writing
    those to a closing transport is expected, not an error, so it is swallowed
    quietly instead of logged as a proxy failure."""
    client = web.WebSocketResponse(max_msg_size=0)
    await client.prepare(request)
    url = COMFY.replace("http://", "ws://").replace("https://", "wss://") + request.path_qs

    def closing(exc):
        return isinstance(exc, (ConnectionResetError, RuntimeError)) or "closing transport" in str(exc)

    try:
        async with _session.ws_connect(url, max_msg_size=0, heartbeat=None) as upstream:
            async def to_upstream():
                async for msg in client:
                    if upstream.closed:
                        break
                    try:
                        if msg.type == WSMsgType.TEXT:
                            await upstream.send_str(msg.data)
                        elif msg.type == WSMsgType.BINARY:
                            await upstream.send_bytes(msg.data)
                        elif msg.type in (WSMsgType.CLOSE, WSMsgType.ERROR):
                            break
                    except Exception as exc:
                        if closing(exc):
                            break
                        raise

            async def to_client():
                async for msg in upstream:
                    if client.closed:
                        break
                    try:
                        if msg.type == WSMsgType.TEXT:
                            await client.send_str(msg.data)
                        elif msg.type == WSMsgType.BINARY:
                            await client.send_bytes(msg.data)
                        elif msg.type in (WSMsgType.CLOSE, WSMsgType.ERROR):
                            break
                    except Exception as exc:
                        if closing(exc):
                            break
                        raise

            await asyncio.gather(to_upstream(), to_client(), return_exceptions=True)
    except Exception as exc:
        log("WS proxy closed: %s" % exc)
    finally:
        if not client.closed:
            await client.close()
    return client


async def recover():
    if llama_active():
        return
    if acquire_lock():
        log("startup recovery: restoring stopped %s" % LLAMA_UNIT)
        await start_llama()
        release_lock()


async def main():
    global _session
    _session = ClientSession()
    await recover()
    app = web.Application(client_max_size=1024 ** 3)
    app.router.add_get("/ws", proxy_ws)
    app.router.add_route("*", "/{tail:.*}", proxy_http)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, LISTEN_HOST, LISTEN_PORT).start()
    log("listening on %s:%s -> %s (llama %s)" % (LISTEN_HOST, LISTEN_PORT, COMFY, LLAMA_UNIT))
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
