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
# Hard ceiling on how long a single /prompt may hold the window guard while waiting
# for the card. Without it a stuck wait wedges every later render with no log line.
WINDOW_OPEN_TIMEOUT = int(os.environ.get("WINDOW_OPEN_TIMEOUT", "180"))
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

# Prometheus state, rendered by /metrics in the text exposition format so the
# arbiter needs no prometheus_client (it runs on the system python, no venv).
STARTED_AT = time.time()
STATS = {
    "windows_total": 0,
    "llama_stops_total": 0,
    "prompts_total": 0,
    "busy_refusals_total": 0,
    "last_window_seconds": 0.0,
}
window_open_since = None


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
    STATS["llama_stops_total"] += 1
    run(["systemctl", "stop", LLAMA_UNIT], timeout=60)
    if not await wait_vram_below(VRAM_FREE_MIB):
        log("ERROR: VRAM %s MiB after stop; restoring" % vram_used())
        await start_llama()
        return "vram-held"
    log("card released: %s MiB in use" % vram_used())
    return "opened"


async def close_window():
    global window_open_since
    if window_open_since:
        STATS["last_window_seconds"] = round(time.time() - window_open_since, 1)
        window_open_since = None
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


async def metrics(_request):
    """Prometheus text exposition, scraped as job="comfyui-arb".

    ComfyUI itself has no /metrics (404), so the numbers that matter for this box are
    assembled here: window state (the thing that decides whether llama.cpp or ComfyUI
    owns the card) plus whatever /queue and /system_stats report right now.
    """
    up, running, pending = 1, -1, -1
    vram_total = vram_free = ram_total = ram_free = 0
    try:
        async with _session.get(COMFY + "/queue", timeout=ClientTimeout(total=3)) as r:
            queue = await r.json()
        running = len(queue.get("queue_running") or [])
        pending = len(queue.get("queue_pending") or [])
    except Exception:
        up = 0
    try:
        async with _session.get(COMFY + "/system_stats",
                                timeout=ClientTimeout(total=3)) as r:
            stats = await r.json()
        system = stats.get("system") or {}
        ram_total = int(system.get("ram_total") or 0)
        ram_free = int(system.get("ram_free") or 0)
        for dev in stats.get("devices") or []:
            vram_total += int(dev.get("vram_total") or 0)
            vram_free += int(dev.get("vram_free") or 0)
    except Exception:
        pass

    def g(name, help_, value):
        return ["# HELP %s %s" % (name, help_), "# TYPE %s gauge" % name, "%s %s" % (name, value)]

    def c(name, help_, value):
        return ["# HELP %s %s" % (name, help_), "# TYPE %s counter" % name, "%s %s" % (name, value)]

    lines = []
    lines += g("comfy_arb_up", "ComfyUI reachable from the arbiter", up)
    lines += g("comfy_arb_window_open", "GPU window currently held for ComfyUI",
               1 if window_open_since else 0)
    lines += g("comfy_arb_window_seconds", "Age of the current window",
               round(time.time() - window_open_since, 1) if window_open_since else 0)
    lines += g("comfy_arb_last_window_seconds", "Duration of the previous window",
               STATS["last_window_seconds"])
    lines += c("comfy_arb_windows_total", "Windows opened since arbiter start",
               STATS["windows_total"])
    lines += c("comfy_arb_llama_stops_total", "Times llama.cpp was stopped for a render",
               STATS["llama_stops_total"])
    lines += c("comfy_arb_prompts_total", "Renders queued through the arbiter",
               STATS["prompts_total"])
    lines += c("comfy_arb_busy_refusals_total", "Renders refused because llama.cpp was busy",
               STATS["busy_refusals_total"])
    lines += g("comfy_arb_queue_running", "ComfyUI executions running", running)
    lines += g("comfy_arb_queue_pending", "ComfyUI executions queued", pending)
    lines += g("comfy_arb_vram_total_bytes", "GPU VRAM total as reported by ComfyUI", vram_total)
    lines += g("comfy_arb_vram_free_bytes", "GPU VRAM free", vram_free)
    lines += g("comfy_arb_ram_total_bytes", "Host RAM total", ram_total)
    lines += g("comfy_arb_ram_free_bytes", "Host RAM free", ram_free)
    lines += g("comfy_arb_uptime_seconds", "Arbiter uptime", round(time.time() - STARTED_AT, 1))
    return web.Response(text="\n".join(lines) + "\n", content_type="text/plain")


async def proxy_http(request):
    global window_open_since
    if request.method == "POST" and request.path.rstrip("/") == "/prompt":
        STATS["prompts_total"] += 1
        async with window_guard:
            if llama_active():
                # lock_handle is not None means this process already holds the flock
                # (a recovery that failed to release it, before the finally above
                # existed). Treat it as ours rather than deciding another job owns the
                # card — that mistake forwarded renders into an occupied GPU.
                if lock_handle is not None or acquire_lock():
                    try:
                        reason = await asyncio.wait_for(open_window(),
                                                        timeout=WINDOW_OPEN_TIMEOUT)
                    except asyncio.TimeoutError:
                        log("window open exceeded %ss — refusing the render"
                            % WINDOW_OPEN_TIMEOUT)
                        release_lock()
                        return web.json_response(
                            {"error": {"type": "arbiter_busy",
                                       "message": "timed out waiting for the card",
                                       "details": "timeout"}}, status=503)
                    log("window %s" % reason)
                    if reason == "opened":
                        STATS["windows_total"] += 1
                        window_open_since = time.time()
                    elif reason == "llama-busy":
                        STATS["busy_refusals_total"] += 1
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
        # finally: a boot-time failure in start_llama must not leave the flock held.
        # It did on 2026-12-05: recover() took the lock while llama was still starting,
        # start_llama() failed to see /health in time, and every later /prompt found the
        # lock "owned by another job", forwarded into a GPU llama still occupied, and
        # hung in ComfyUI's model load.
        try:
            log("startup recovery: restoring stopped %s" % LLAMA_UNIT)
            await start_llama()
        finally:
            release_lock()


async def main():
    global _session
    _session = ClientSession()
    await recover()
    app = web.Application(client_max_size=1024 ** 3)
    app.router.add_get("/ws", proxy_ws)
    app.router.add_get("/metrics", metrics)
    app.router.add_route("*", "/{tail:.*}", proxy_http)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, LISTEN_HOST, LISTEN_PORT).start()
    log("listening on %s:%s -> %s (llama %s)" % (LISTEN_HOST, LISTEN_PORT, COMFY, LLAMA_UNIT))
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
