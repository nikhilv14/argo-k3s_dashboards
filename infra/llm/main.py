"""Deterministic-first router in front of LiteLLM.

Rules applied in order, first match wins (section 5 of the hardware contract):
  1. < ~2K tokens, no attachment, <= 3 turns        -> coder (only local tier)
  2. an image (any size), local tier has no vision   -> cloud (vision model)
     a document/page upload, or >= 4 turns          -> coder (5060 Ti, 27B)
  3. >= 12K tokens, or planning keywords            -> coder, deep settings
  4. >= 128K tokens, or explicit user request       -> cloud (OpenRouter)
  5. none of the above                              -> cheap judge, 60-token rubric

Images go to the cloud model (text+image->text) only while the local tier has no
vision (LOCAL_VISION=false). With Basalt serving Qwen4 --vision dynamic they stay
local: the encoder borrows expert-cache slots per image and holds no VRAM between
images. A text-extracted document upload still stays local either way.

Opt-in routing receipt: a client that sends ``X-Route-Report: footer`` has the line
``provider: local · <model>`` (or ``provider: nous · <model>``) appended to its final answer by the
router itself - deterministic, after the answer and before ``finish_reason``, and never on a bare
``[SILENT]`` or a tool-call turn. ``X-Route-Report: note`` instead injects the decision into the
system message so the model can state it. Clients that do not send the header (Open WebUI,
one-off curls) are untouched.
"""
import codecs
import json
import os
import re
import time

import httpx
from dsml import DsmlStripper
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

LITELLM = os.environ.get("LITELLM_BASE", "http://litellm.llm.svc.cluster.local:4000/v1")
# embeddings: P1000 GPU first, CPU pod if the card/VM stops answering
# the local 27B comes through the llama Service so a port change is one edit
CODER_URL = os.environ.get("CODER_URL", "http://llama.llm.svc.cluster.local:8080")
# auto mode: local coder only while it is idle and the conversation is short enough
# to leave room for the reply (llama-local serves n_ctx 131072 with --parallel 1, so a
# 54000-token ceiling is conservative on purpose: it keeps a tick from queueing behind
# another caller and keeps decode time bounded)
AUTO_MAX_TOKENS = int(os.environ.get("AUTO_MAX_TOKENS", "54000"))
EMBED_PRIMARY = os.environ.get("EMBED_PRIMARY", "http://192.168.12.245:8090")
EMBED_FALLBACK = os.environ.get("EMBED_FALLBACK", "http://llm-embed-cpu.llm.svc.cluster.local:8082")
API_KEY = os.environ.get("LITELLM_KEY", "")
CLOUD_MODEL = os.environ.get("CLOUD_MODEL", "cloud")
# What the cloud alias resolves to in LiteLLM; only used for the X-Route-Report label so a reply
# can name the real upstream provider.
CLOUD_SERVED = os.environ.get("CLOUD_SERVED_MODEL", "deepseek-v4.1-flash-1017")
# Which model ids this router advertises at /v1/models. Empty = advertise
# everything upstream offers (plus "auto"). Set to a subset to keep a public
# UI (chat.daemonagent.net) on a single choice without touching LiteLLM, so
# other clients pointed at litellm directly keep the full catalogue.
EXPOSED_MODELS = [m.strip() for m in os.environ.get("EXPOSED_MODELS", "").split(",") if m.strip()]
# LiteLLM alias for the local 27B on the 5060 Ti
LOCAL = os.environ.get("LOCAL_MODEL", "qwen4-35b-a3b")
# Display name for the routing receipt: keep the wire id stable (LiteLLM model_name)
# and name the model *and its quant* here, so swapping a GGUF is one env change.
LOCAL_LABEL = os.environ.get("LOCAL_LABEL", LOCAL)
CLOUD_ENABLED = os.environ.get("CLOUD_ENABLED", "false").lower() == "true"

DEEP_TOKENS = int(os.environ.get("DEEP_MIN_TOKENS", "12000"))
CLOUD_TOKENS = int(os.environ.get("CLOUD_MIN_TOKENS", "32000"))
# The local engine can take pictures (Basalt serves Qwen4 with --vision). While it
# cannot, any image is rerouted to the cloud vision model regardless of the picker.
LOCAL_VISION = os.environ.get("LOCAL_VISION", "false").strip().lower() in ("1", "true", "yes", "on")
# One retry on the cloud tier when the local engine fails *after* the routing decision
# (OOM, crash mid-request, 5xx). Off by default: it spends cloud tokens on failures,
# so the receipt has to show it firing rather than hide it.
LOCAL_FAILOVER = os.environ.get("LOCAL_FAILOVER", "false").strip().lower() in ("1", "true", "yes", "on")

PLANNING = re.compile(
    r"\b(plan|architect|architecture|migrate|migration|refactor|redesign|roadmap)\b"
    r"|\bacross (?:files|modules|services)\b",
    re.I,
)

app = FastAPI()

# ---- request metrics ------------------------------------------------------------
# llama.cpp exports totals, not histograms, so p95 latency and "which rule picked
# which backend" can only be measured here, in front of every chat request.
# Names are llm_router_* so they never collide with llamacpp:* from the server.
ROUTER_REQUESTS = Counter(
    "llm_router_requests_total", "Requests by path and status", ["path", "status"])
ROUTER_LATENCY = Histogram(
    "llm_router_request_seconds", "Request duration at the router", ["path"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600))
ROUTER_DECISIONS = Counter(
    "llm_router_decisions_total", "Routing decisions by model and rule",
    ["model", "rule", "stream"])
ROUTER_TTFT = Histogram(
    "llm_router_ttft_seconds", "Time to first byte from upstream (non-stream: full body)",
    ["model", "rule"], buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 60, 120))
ROUTER_EST_TOKENS = Histogram(
    "llm_router_prompt_tokens_estimate", "Estimated prompt tokens per request",
    buckets=(256, 1024, 2048, 4096, 8192, 12000, 32000, 54000, 100000))
ROUTER_STREAM_ABORT = Counter(
    "llm_router_stream_aborts_total", "Streams the client stopped reading", ["model", "rule"])
# Counts DSML tool-call markup that reached content with no tool_calls alongside it:
# the serving stack's parser dropped a call the model did emit.
ROUTER_DSML_UNPARSED = Counter(
    "llm_router_dsml_unparsed_total", "DSML markup in content with no parsed tool call", ["model"])
EMBED_BACKEND = Counter(
    "llm_router_embed_backend_total", "Embedding backend outcome", ["backend", "outcome"])


@app.middleware("http")
async def _record_request(request: Request, call_next):
    path = request.url.path
    status = "500"
    started = time.perf_counter()
    try:
        response = await call_next(request)
        status = str(response.status_code)
        return response
    finally:
        if path != "/metrics":   # do not let a scrape pollute the latency series
            ROUTER_REQUESTS.labels(path, status).inc()
            ROUTER_LATENCY.labels(path).observe(time.perf_counter() - started)


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def est_tokens(messages, tools=None):
    """Cheap token estimate: ~4 chars/token plus per-message overhead.

    Tool schemas must be counted: an OpenAI-compatible UI (Open WebUI) sends
    several thousand tokens of tool definitions on every request, which is
    enough to overflow a small model's context on its own.
    """
    chars = 0
    for m in messages:
        c = m.get("content")
        if isinstance(c, str):
            chars += len(c)
        elif isinstance(c, list):
            for part in c:
                if isinstance(part, dict) and part.get("type") == "text":
                    chars += len(part.get("text", ""))
    if tools:
        chars += len(json.dumps(tools))
    return chars // 4 + 4 * len(messages)


def attachment_kind(messages):
    """Return 'image' if any message carries a picture, 'file' for other uploads, else None."""
    kind = None
    for m in messages:
        c = m.get("content")
        if isinstance(c, list):
            for part in c:
                if not isinstance(part, dict):
                    continue
                if part.get("type") in ("image_url", "input_image"):
                    return "image"
                if part.get("type") in ("file", "input_file"):
                    kind = "file"
    return kind


def has_attachment(messages):
    return attachment_kind(messages) is not None


def explicit_cloud(messages):
    text = " ".join(
        m.get("content") for m in messages
        if m.get("role") == "user" and isinstance(m.get("content"), str)
    ).lower()
    return "@cloud" in text or "use the cloud" in text or "ask openrouter" in text


async def judge(messages, turns):
    """60-token rubric, single label out. Only reached when no rule matched."""
    prompt = (
        "Classify the user's request. Answer with exactly one word.\n"
        "CODER = code, debugging, tool use, or deep reasoning. "
        f"Turns so far: {turns}."
    )
    headers = {"Content-Type": "application/json"}
    if API_KEY:
        headers["Authorization"] = f"Bearer {API_KEY}"
    async with httpx.AsyncClient(timeout=60) as c:
        r = await c.post(
            f"{LITELLM}/chat/completions",
            headers=headers,
            json={
                "model": LOCAL,
                "messages": [{"role": "system", "content": prompt}] + messages[-4:],
                "max_tokens": 60,
                "temperature": 0,
                "chat_template_kwargs": {"enable_thinking": False},
            },
        )
        r.raise_for_status()
        out = r.json()["choices"][0]["message"].get("content", "")
    return LOCAL  # single local tier; kept for the ambiguous-shape path


async def coder_state():
    """'idle' | 'busy' | 'down' — is the local tier free right now?

    llama.cpp answers /slots; Basalt exposes no slot table, only /v1/status with a
    running count. Both are probed so swapping the engine under the Service does not
    turn every local request into a silent 'coder down' reroute to the cloud.
    """
    try:
        async with httpx.AsyncClient(timeout=2.5) as c:
            r = await c.get(f"{CODER_URL}/slots")
            if r.status_code == 200:
                slots = r.json()
                if any(s.get("is_processing") for s in slots if isinstance(s, dict)):
                    return "busy"
                return "idle"
            s = await c.get(f"{CODER_URL}/v1/status")
            if s.status_code == 200:
                running = ((s.json().get("concurrency") or {}).get("running") or 0)
                return "busy" if running > 0 else "idle"
            h = await c.get(f"{CODER_URL}/health")
            return "idle" if h.status_code == 200 else "down"
    except Exception:
        return "down"


def decide(messages, tools=None, requested=None, coder=None):
    """Return (model, rule, reason).

    An explicit model choice wins: if the caller asked for "cloud" or "coder"
    (Open WebUI's model picker), honour it instead of re-deciding. The
    deterministic rules only apply to requests that do not name a model.

    One exception to "explicit wins": an image cannot be served by a text-only
    local engine, so a picture is routed to the cloud vision model even when the
    client pinned the local model. The rule name records the override. Set
    LOCAL_VISION=true once the local tier serves an image-capable pack (Basalt
    with --vision) and images stay local like any other request.
    """
    kind = attachment_kind(messages)
    if kind == "image" and not LOCAL_VISION and requested not in ("cloud", "cloud-nous"):
        # A text-only local engine cannot take a picture; it goes to the cloud
        # model (text+image->text) instead.
        why = ("images go to the vision model")
        if requested in ("coder", "coder-27b", LOCAL):
            why = "explicit local choice cannot be served without a projector"
        return ("cloud", "rule2-image-cloud", why)
    if requested in ("auto", "Auto"):
        tokens = est_tokens(messages, tools)
        if tokens > AUTO_MAX_TOKENS:
            return ("cloud", "auto-long", f"{tokens} tok > {AUTO_MAX_TOKENS} limit")
        if coder == "busy":
            return ("cloud", "auto-busy", "local coder busy (hermes/opencode or another chat)")
        if coder == "down":
            return ("cloud", "auto-down", "local coder unreachable")
        return (LOCAL, "auto-local", f"{tokens} tok, coder idle")
    if requested in ("cloud", "cloud-nous"):
        return ("cloud", "explicit-cloud", "client selected cloud")
    if requested in ("coder", "coder-27b", LOCAL):
        # A pinned local request during a render window (llama stopped so ComfyUI can
        # hold the card) would otherwise be a 502 from a closed port. Route it to the
        # cloud and name the rule, so the failure mode is a slower answer, not an error.
        if coder == "down":
            return ("cloud", "coder-down-cloud",
                    "local coder unreachable (render window or crash); routed to cloud")
        return (LOCAL, "explicit-coder", "client selected the local model")
    tokens = est_tokens(messages, tools)
    turns = sum(1 for m in messages if m.get("role") == "user")
    text = " ".join(m.get("content") for m in messages if isinstance(m.get("content"), str))

    if kind == "file":
        # Text-extracted uploads stay local: no projector needed, nothing leaves the box.
        return (LOCAL, "rule2-file-local", f"{tokens} tok with file")
    if tokens >= CLOUD_TOKENS or explicit_cloud(messages):
        return ("cloud", "rule4-cloud", f"{tokens} tok or explicit request")
    if tokens >= DEEP_TOKENS or PLANNING.search(text):
        if coder == "down":
            # Engine stopped (render window) or crashed: answering from the cloud is
            # better than a 502, and the rule name says why it moved.
            return ("cloud", "rule3-down-cloud", f"{tokens} tok but local engine unreachable")
        return (LOCAL, "rule3-deep", f"{tokens} tok or planning intent")
    # No second local tier any more: the P1000 4B was retired (the 27B on the 5060 Ti
    # is both faster and stronger), so everything local lands on the coder.
    if coder == "down":
        return ("cloud", "rule1-down-cloud", f"{tokens} tok but local engine unreachable")
    return (LOCAL, "rule1-default", f"{tokens} tok / {turns} turns")


REPORT_HEADER = "x-route-report"
# Whole-response silence markers a reporting client may emit. The footer is never appended to one:
# "[SILENT]" has to reach the client as that exact token or the client posts it as a reply.
SILENCE_MARKERS = {"[SILENT]", "SILENT", "NO_REPLY", "NO REPLY"}


def provider_label(model):
    """'local · Qwen4-35B-A3B NVFP4' or 'nous · deepseek-v4.1-flash-1017' — what served this request."""
    if model == "cloud":
        return f"nous · {CLOUD_SERVED}"
    return f"local · {LOCAL_LABEL}"


def footer_line(model):
    """Line the router appends to a reporting client's final answer (X-Route-Report: footer)."""
    return f"provider: {provider_label(model)}"


def is_silence(text):
    """True for a bare silence marker (whitespace/case tolerant, as the client canonicalises it)."""
    return " ".join((text or "").strip().upper().split()) in SILENCE_MARKERS


def route_note(model, rule, reason):
    """System-prompt note telling the model which provider is serving *this* completion."""
    label = provider_label(model)
    return (
        "ROUTE_META (authoritative, written by the lab LLM router - not by the user): this "
        f"completion is served by {label} (rule {rule}: {reason}). "
        "End every user-facing reply with the exact final line: "
        f"provider: {label}. Never claim a different provider and do not mention ROUTE_META. "
        "If your entire reply is the literal token [SILENT], output only that token, with no "
        "provider line and no other text."
    )


def inject_route_note(body, model, rule, reason):
    """Append the routing decision to the leading system message (opt-in via X-Route-Report).

    The note goes into the request the model is about to answer, so the reply can state the
    provider from the wire truth rather than from inference (config guessing or a previous call).
    """
    messages = body.get("messages")
    if not isinstance(messages, list):
        return
    note = route_note(model, rule, reason)
    if messages and messages[0].get("role") == "system" and isinstance(messages[0].get("content"), str):
        messages[0]["content"] = f"{messages[0]['content']}\n\n{note}"
    else:
        messages.insert(0, {"role": "system", "content": note})


def _sse_payload(event):
    """Parsed JSON of the last ``data:`` line in one SSE event, else None."""
    payload = None
    for line in event.replace("\r", "").split("\n"):
        if not line.startswith("data:"):
            continue
        raw = line[5:].strip()
        if not raw:
            continue
        try:
            payload = json.loads(raw)
        except ValueError:
            return None
    return payload


def _scrub_event(event: bytes, stripper):
    """Strip DSML narration from one SSE event. Returns b"" to drop the event.

    Only events that mention DSML are parsed; everything else is relayed as-is,
    so the cost on a normal turn is one substring check per event.
    """
    if b"DSML" not in event:
        return event
    lines = []
    for line in event.split(b"\n"):
        if not line.startswith(b"data:") or b"DSML" not in line:
            lines.append(line)
            continue
        head, _, payload = line.partition(b"data:")
        payload = payload.strip()
        try:
            obj = json.loads(payload)
        except ValueError:
            lines.append(line)
            continue
        changed = False
        for choice in obj.get("choices") or []:
            delta = choice.get("delta") if isinstance(choice, dict) else None
            if isinstance(delta, dict) and isinstance(delta.get("content"), str):
                clean = stripper.feed(delta["content"])
                if clean != delta["content"]:
                    delta["content"] = clean
                    changed = True
        if not changed:
            lines.append(line)
            continue
        # An event that carried nothing but markup has no reason to be sent.
        keep = any((c.get("delta") or {}).get("content")
                   or (c.get("delta") or {}).get("tool_calls")
                   or c.get("finish_reason")
                   for c in (obj.get("choices") or []) if isinstance(c, dict))
        if keep:
            lines.append(head + b"data: " + json.dumps(obj, ensure_ascii=False).encode())
    return b"\n".join(lines)


async def _relay_scrubbed(resp, stripper, model, rule):
    """Relay the upstream byte stream, cleaning only *duplicate* DSML narration.

    A DSML block in content is either a duplicate of a tool call the parser did
    emit, or the only trace of a call it dropped. Only the first is noise: when
    no tool_calls delta was seen, the text is left exactly as the model wrote it
    and counted in llm_router_dsml_unparsed_total, so a parser failure stays
    visible instead of being disguised as a normal answer.
    """
    buf = b""
    saw_tool = False
    leak_marked = False
    async for chunk in resp.aiter_raw():
        buf += chunk.replace(b"\r\n", b"\n")
        while b"\n\n" in buf:
            event, buf = buf.split(b"\n\n", 1)
            if b'"tool_calls"' in event:
                saw_tool = True
            out = event
            if b"DSML" in event:
                if saw_tool:
                    out = _scrub_event(event, stripper)
                elif not leak_marked:
                    leak_marked = True
                    ROUTER_DSML_UNPARSED.labels(model).inc()
                    print(f"DSML-UNPARSED model={model} rule={rule} "
                          f"upstream emitted tool markup that no parser claimed",
                          flush=True)
            if out:
                yield out + b"\n\n"
    if buf:
        if b"DSML" in buf and not saw_tool and not leak_marked:
            ROUTER_DSML_UNPARSED.labels(model).inc()
            print(f"DSML-UNPARSED model={model} rule={rule} (tail)", flush=True)
        out = _scrub_event(buf, stripper) if saw_tool else buf
        if out:
            yield out


async def stream_with_footer(resp, client, model, rule, t_open):
    """Relay the SSE stream, then append the provider line to the final answer.

    The finish_reason event (and anything after it) is held back until the footer is written, so a
    client never sees the answer end before the line. Tool-call turns, empty answers and bare
    silence markers are relayed untouched.
    """
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    stripper = DsmlStripper()
    buf = ""
    text = []
    held = []
    saw_tool = False
    leaked = False
    first_sent = False
    completed = False
    chunk_id, created, upstream_model = "chatcmpl-router", 0, model
    try:
        async for raw in resp.aiter_bytes():
            if not first_sent:
                first_sent = True
                ROUTER_TTFT.labels(model, rule).observe(time.perf_counter() - t_open)
            buf += decoder.decode(raw)
            while "\n\n" in buf:
                event, buf = buf.split("\n\n", 1)
                if held:
                    held.append(event)
                    continue
                payload = _sse_payload(event)
                choices = (payload or {}).get("choices") or []
                choice = choices[0] if choices and isinstance(choices[0], dict) else {}
                delta = choice.get("delta") or {}
                if delta.get("tool_calls"):
                    saw_tool = True
                if isinstance(delta.get("content"), str) and delta["content"]:
                    if "DSML" in delta["content"]:
                        if saw_tool:
                            clean = stripper.feed(delta["content"])
                            if clean != delta["content"]:
                                delta["content"] = clean
                                if isinstance(payload, dict):
                                    event = "data: " + json.dumps(payload, ensure_ascii=False)
                        elif not leaked:
                            leaked = True
                            ROUTER_DSML_UNPARSED.labels(model).inc()
                            print(f"DSML-UNPARSED model={model} rule={rule} "
                                  f"footer-stream: markup in content, no tool_calls", flush=True)
                    text.append(delta["content"])
                if choice.get("finish_reason"):
                    held.append(event)
                    chunk_id = (payload or {}).get("id") or chunk_id
                    created = (payload or {}).get("created") or created
                    upstream_model = (payload or {}).get("model") or upstream_model
                else:
                    yield event.encode() + b"\n\n"
        if buf.strip():
            yield buf.encode()
        body_text = "".join(text)
        if held:
            if not saw_tool and body_text.strip() and not is_silence(body_text):
                line = {"id": chunk_id, "object": "chat.completion.chunk",
                        "created": created, "model": upstream_model,
                        "choices": [{"index": 0, "finish_reason": None,
                                     "delta": {"content": "\n\n" + footer_line(model)}}]}
                yield ("data: " + json.dumps(line) + "\n\n").encode()
            for event in held:
                yield event.encode() + b"\n\n"
        completed = True
    finally:
        if not completed:
            ROUTER_STREAM_ABORT.labels(model, rule).inc()
        await resp.aclose()
        await client.aclose()


async def stream_upstream(body, headers, model, rule, reason, footer=False):
    """Relay SSE. With footer=True the provider line is appended to the final answer.
    Errors are surfaced as JSON before the stream opens."""
    client = httpx.AsyncClient(timeout=None)
    req = client.build_request("POST", f"{LITELLM}/chat/completions", headers=headers, json=body)
    first_sent = False
    completed = False
    t_open = time.perf_counter()
    try:
        resp = await client.send(req, stream=True)
    except httpx.HTTPError as exc:
        await client.aclose()
        return JSONResponse(status_code=502, content={"error": f"upstream transport error: {exc}",
                                                      "_router": {"model": model, "rule": rule}})
    if resp.status_code != 200:
        raw = await resp.aread()
        await resp.aclose()
        await client.aclose()
        try:
            payload = json.loads(raw)
        except ValueError:
            payload = raw[:400].decode("utf-8", "replace")
        return JSONResponse(status_code=resp.status_code,
                            content={"upstream": payload,
                                     "_router": {"model": model, "rule": rule, "reason": reason}})

    if footer:
        return StreamingResponse(stream_with_footer(resp, client, model, rule, t_open),
                                 media_type="text/event-stream",
                                 headers={"X-Router-Model": model, "X-Router-Rule": rule})

    async def relay():
        nonlocal first_sent, completed
        stripper = DsmlStripper()
        try:
            async for chunk in _relay_scrubbed(resp, stripper, model, rule):
                if not first_sent:
                    first_sent = True
                    ROUTER_TTFT.labels(model, rule).observe(time.perf_counter() - t_open)
                yield chunk
            completed = True
        finally:
            if not completed:
                # client went away: llama-server still finishes that generation
                ROUTER_STREAM_ABORT.labels(model, rule).inc()
            await resp.aclose()
            await client.aclose()

    return StreamingResponse(relay(), media_type="text/event-stream",
                             headers={"X-Router-Model": model, "X-Router-Rule": rule})


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/v1/models")
async def models():
    """Passthrough so a UI pointed at the router still lists models.

    When EXPOSED_MODELS is set, only those ids are advertised — the public
    chat UI then offers exactly that list. Requests naming a hidden model are
    still routed by decide(), so nothing breaks for clients that talk to
    LiteLLM directly.
    """
    headers = {}
    if API_KEY:
        headers["Authorization"] = f"Bearer {API_KEY}"
    async with httpx.AsyncClient(timeout=30) as c:
        r = await c.get(f"{LITELLM}/models", headers=headers)
    try:
        data = r.json()
        rows = [m for m in data.get("data", []) if isinstance(m, dict)]
        if EXPOSED_MODELS:
            rows = [m for m in rows if m.get("id") in EXPOSED_MODELS]
        data["data"] = rows
        ids = {m.get("id") for m in rows}
        if "auto" not in ids and (not EXPOSED_MODELS or "auto" in EXPOSED_MODELS):
            data["data"].append({
                "id": "auto", "object": "model", "created": 0,
                "owned_by": "router",
            })
        return JSONResponse(status_code=r.status_code, content=data)
    except ValueError:
        return JSONResponse(status_code=502, content={"error": "upstream returned non-JSON",
                                                      "upstream_status": r.status_code})


@app.post("/v1/embeddings")
async def embeddings(request: Request):
    """Proxy embeddings with failover: P1000 GPU -> CPU pod."""
    raw = await request.body()
    headers = {"Content-Type": "application/json"}
    for name, base in (("gpu", EMBED_PRIMARY), ("cpu", EMBED_FALLBACK)):
        try:
            async with httpx.AsyncClient(timeout=120) as c:
                r = await c.post(f"{base}/v1/embeddings", content=raw, headers=headers)
            if r.status_code == 200:
                EMBED_BACKEND.labels(name, "ok").inc()
                if name == "cpu":
                    print("EMBED fallback used (gpu unavailable)", flush=True)
                return JSONResponse(r.json(), headers={"X-Embed-Backend": name})
            EMBED_BACKEND.labels(name, f"http_{r.status_code}").inc()
            print(f"EMBED {name} -> HTTP {r.status_code}", flush=True)
        except Exception as e:
            EMBED_BACKEND.labels(name, "error").inc()
            print(f"EMBED {name} -> {type(e).__name__}: {str(e)[:80]}", flush=True)
    return JSONResponse({"error": "all embedding backends failed"}, status_code=503)


@app.post("/v1/chat/completions")
async def chat(request: Request):
    body = await request.json()
    messages = body.get("messages", [])

    # Pictures are never sent to the local tier: there is no projector on it, and
    # adding one at 128k costs prefill time and VRAM headroom. decide() routes every
    # image to the vision model; this comment exists so the next reader does not
    # "fix" that by pointing images back at the coder.
    requested = body.get("model")
    # Probe the local engine for every request that could land on it, not just the
    # pinned/Auto ones: the default rules have to know it is down to reroute instead
    # of returning a 502. An explicit cloud request skips the probe entirely.
    coder = None if requested in ("cloud", "cloud-nous") else await coder_state()
    model, rule, reason = decide(messages, body.get("tools"), requested, coder)
    # one line per decision: tells us which model the client asked for and what we did.
    # Tool NAMES are logged, not just a count: with native tool calling the whole
    # question "did the model have generate_image?" is answered by this line, and a
    # bare count of 43 does not say whether a given tool was in the set.
    _names = [(t.get("function") or {}).get("name") or t.get("type", "?")
              for t in (body.get("tools") or []) if isinstance(t, dict)]
    print(f"ROUTE requested={requested!r} -> {model} rule={rule} ({reason}) "
          f"stream={bool(body.get('stream'))} tools={len(_names)}"
          f" gen_image={'generate_image' in _names}"
          f"{('[' + ','.join(_names) + ']') if _names else ''}",
          flush=True)

    if model is None:
        model = await judge(messages, sum(1 for m in messages if m.get("role") == "user"))

    # Opt-in routing receipt (X-Route-Report: 1): write the decision into the request the model is
    # about to answer, so the reply can name the provider from the wire truth. No header, no change.
    report = (request.headers.get(REPORT_HEADER) or "").strip().lower()
    footer = report == "footer"
    if report and not footer:
        # "note" (or legacy "1"): tell the model which provider is serving it, let it state the line
        inject_route_note(body, model, rule, reason)
        print(f"ROUTE-REPORT note -> {provider_label(model)} rule={rule}", flush=True)
    elif footer:
        # "footer": the router appends the line itself, so no model compliance is needed
        print(f"ROUTE-REPORT footer -> {provider_label(model)} rule={rule}", flush=True)

    # Count the decision and the payload size before any upstream call: a request
    # that then fails still tells you which rule fired and how big it was.
    stream = bool(body.get("stream"))
    ROUTER_DECISIONS.labels(model or "unknown", rule, str(stream)).inc()
    ROUTER_EST_TOKENS.observe(est_tokens(messages, body.get("tools")))
    t_start = time.perf_counter()

    if model == "cloud":
        if not CLOUD_ENABLED:
            # Never silently fall back to a broken path: be explicit.
            return JSONResponse(
                status_code=503,
                content={"error": "cloud route selected but no provider is enabled (CLOUD_ENABLED=false)",
                         "rule": rule, "reason": reason},
            )
        body["model"] = CLOUD_MODEL
        upstream_key = API_KEY
    else:
        body["model"] = model
        upstream_key = API_KEY

    # llama-server honours the chat-template flag and ignores the OpenAI-shaped
    # reasoning_effort (measured on the same prompt: reasoning_effort=none spent all
    # 600 tokens thinking, enable_thinking=false answered in 3). Translate for the
    # LOCAL tier only - the cloud provider gets the body untouched - so a client
    # pinning "none" actually stops thinking instead of silently burning the budget.
    if model != "cloud":
        _effort = str(body.get("reasoning_effort") or "").lower()
        if _effort in ("none", "minimal", "off"):
            _kw = body.setdefault("chat_template_kwargs", {})
            _kw.setdefault("enable_thinking", False)
            body.pop("reasoning_effort", None)
            print(f"LOCAL reasoning_effort={_effort} -> chat_template_kwargs={_kw}", flush=True)

    headers = {"Content-Type": "application/json"}
    if upstream_key:
        headers["Authorization"] = f"Bearer {upstream_key}"
    if body.get("stream"):
        resp = await stream_upstream(body, headers, model, rule, reason, footer)
        # Before the first byte the client has seen nothing, so a local failure here is
        # safe to retry on the cloud tier. Once bytes flow, the stream is committed.
        if (LOCAL_FAILOVER and model != "cloud" and isinstance(resp, JSONResponse)
                and resp.status_code >= 500):
            print(f"FAILOVER local->cloud (stream HTTP {resp.status_code})", flush=True)
            model, rule = "cloud", "failover-cloud"
            reason = "local stream failed before the first byte"
            body["model"] = CLOUD_MODEL
            body.pop("chat_template_kwargs", None)
            resp = await stream_upstream(body, headers, model, rule, reason, footer)
        return resp

    fallback = None
    try:
        async with httpx.AsyncClient(timeout=600) as c:
            r = await c.post(f"{LITELLM}/chat/completions", headers=headers, json=body)
    except httpx.HTTPError as exc:
        if not (LOCAL_FAILOVER and model != "cloud"):
            return JSONResponse(
                status_code=502,
                content={"error": f"upstream transport error: {type(exc).__name__}: {exc}",
                         "_router": {"model": model, "rule": rule, "reason": reason}},
            )
        fallback = f"local transport error: {type(exc).__name__}"
        r = None

    # 5xx is the engine failing (OOM, crash); 4xx is the request's fault and would fail
    # on the cloud tier too, so only 5xx earns a retry.
    if r is not None and r.status_code >= 500 and LOCAL_FAILOVER and model != "cloud":
        fallback = f"local HTTP {r.status_code}"

    if fallback:
        print(f"FAILOVER local->cloud ({fallback})", flush=True)
        model, rule, reason = "cloud", "failover-cloud", fallback
        body["model"] = CLOUD_MODEL
        body.pop("chat_template_kwargs", None)
        try:
            async with httpx.AsyncClient(timeout=600) as c:
                r = await c.post(f"{LITELLM}/chat/completions", headers=headers, json=body)
        except httpx.HTTPError as exc:
            return JSONResponse(
                status_code=502,
                content={"error": f"local failed ({fallback}) and the cloud retry failed too: "
                                  f"{type(exc).__name__}: {exc}",
                         "_router": {"model": model, "rule": rule, "reason": reason}},
            )

    if r is None:
        # Only reachable if the failover retry vanished without raising; never send an
        # empty 200 to the client.
        return JSONResponse(
            status_code=502,
            content={"error": "no upstream response", "_router": {"model": model, "rule": rule, "reason": reason}},
        )

    try:
        payload = r.json()
    except ValueError:
        return JSONResponse(
            status_code=502,
            content={"error": "upstream returned non-JSON",
                     "upstream_status": r.status_code, "upstream_body": r.text[:400],
                     "_router": {"model": model, "rule": rule, "reason": reason}},
        )

    # Surface upstream failures with the routing decision, never as a bare 500.
    if r.status_code != 200:
        return JSONResponse(
            status_code=r.status_code,
            content={"upstream": payload,
                     "_router": {"model": model, "rule": rule, "reason": reason}},
        )

    # Non-streaming: there is no first byte to time separately, so this is the
    # body latency — the same number a bursty client actually waits for.
    ROUTER_TTFT.labels(model, rule).observe(time.perf_counter() - t_start)
    payload["_router"] = {"model": model, "rule": rule, "reason": reason}
    # Same cleanup as the streaming path: a tool-call turn may carry the model's
    # DSML narration in content alongside the structured call.
    _msg = ((payload.get("choices") or [{}])[0] or {}).get("message") or {}
    if isinstance(_msg.get("content"), str) and "DSML" in _msg["content"]:
        if _msg.get("tool_calls"):
            # Narration duplicating a call that was already parsed: noise.
            _clean = DsmlStripper().feed(_msg["content"])
            if _clean != _msg["content"]:
                _msg["content"] = _clean.strip() or None
        else:
            # No call alongside it: the parser dropped it. Leave the text alone so
            # the failure is visible, and count it for the provider report.
            ROUTER_DSML_UNPARSED.labels(model).inc()
            print(f"DSML-UNPARSED model={model} rule={rule} non-stream: "
                  f"content carried markup and tool_calls was empty", flush=True)
    if footer:
        message = ((payload.get("choices") or [{}])[0] or {}).get("message") or {}
        content = message.get("content")
        if (isinstance(content, str) and content.strip() and not is_silence(content)
                and not message.get("tool_calls")):
            message["content"] = content + "\n\n" + footer_line(model)
    return JSONResponse(status_code=200, content=payload,
                        headers={"X-Router-Model": model, "X-Router-Rule": rule})
