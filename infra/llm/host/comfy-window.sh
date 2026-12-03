#!/usr/bin/env bash
# comfy-window — time-share one GPU between llama.cpp and ComfyUI.
#
# llama.cpp has priority. A render only happens inside a "window": the arbiter
# waits until the LLM has been idle for IDLE_SECONDS, stops it, hands the whole
# card to ComfyUI for the queued jobs, frees ComfyUI's models, then starts the
# LLM again and waits for /health before returning.
#
# Why a window and not a side-by-side: the 27B at 128k q4_0 KV holds ~13.9 of
# 16.3 GB. SD1.5 might squeeze into the spare ~2.4 GB, SDXL and Flux cannot.
# And llama.cpp cannot be paused — stopping it mid-generation loses the KV cache
# and the client's stream — so the only correct gate is "idle for a while".
#
# While the window is open the llama unit is STOPPED, so the router's
# coder-down-cloud rule sends pinned-local chat to the cloud instead of 502ing.
#
# Usage:
#   comfy-window run workflow1.json [workflow2.json ...]   # API-format graphs
#   comfy-window run --dry-run wf.json                     # no stop, no render
#   comfy-window status                                    # what is holding the card
#
# Exit codes: 0 ok | 1 usage/config | 2 llama busy past DRAIN_TIMEOUT |
#             3 vram not released | 9 window already open | 11 ComfyUI unreachable |
#             12 render failed | 13 restore failed
set -euo pipefail

LLAMA_UNIT="${LLAMA_UNIT:-llama-local.service}"
LLAMA_URL="${LLAMA_URL:-http://192.168.12.243:8000}"
COMFY_URL="${COMFY_URL:-http://192.168.12.243:8188}"
IDLE_SECONDS="${IDLE_SECONDS:-30}"        # how long the LLM must be idle before we take the card
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-600}"     # give up waiting for idle after this
VRAM_FREE_MIB="${VRAM_FREE_MIB:-800}"     # card is "released" below this
RESTORE_TIMEOUT="${RESTORE_TIMEOUT:-180}" # wait for llama /health after restart
WINDOW_MAX="${WINDOW_MAX:-900}"           # hard cap; interrupt renders past this
LOCK="${LOCK:-/run/comfy-window.lock}"
DRY_RUN="${DRY_RUN:-0}"

say()  { printf '%s comfy-window: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }
die()  { local code="${2:-1}"; say "ERROR: $1"; exit "$code"; }

vram_used() { nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits | head -1 | tr -dc '0-9'; }

llama_busy() {
  # 0 = busy or unknown-but-up, 1 = idle or down
  local out
  out=$(curl -fsS --max-time 3 "$LLAMA_URL/slots" 2>/dev/null) || return 1   # down = not busy
  printf '%s' "$out" | jq -e 'any(.; .is_processing == true)' >/dev/null 2>&1
}

llama_health() { curl -fsS --max-time 3 "$LLAMA_URL/health" >/dev/null 2>&1; }

comfy_up() {
  curl -fsS --max-time 5 "$COMFY_URL/system_stats" >/dev/null 2>&1
}

wait_idle() {
  local deadline=$((SECONDS + DRAIN_TIMEOUT)) idle_since=0
  while (( SECONDS < deadline )); do
    if llama_busy; then
      idle_since=0
    else
      (( idle_since == 0 )) && idle_since=$SECONDS
      if (( SECONDS - idle_since >= IDLE_SECONDS )); then
        say "llama idle for ${IDLE_SECONDS}s — taking the card"
        return 0
      fi
    fi
    sleep 5
  done
  return 2
}

wait_vram_below() {
  local target=$1 deadline=$((SECONDS + 90)) used
  while (( SECONDS < deadline )); do
    used=$(vram_used)
    if (( used < target )); then return 0; fi
    sleep 2
  done
  return 3
}

# ---------------------------------------------------------------- state machine
PHASE="idle"
RESTORED=0

restore() {
  local rc=$?
  (( RESTORED == 1 )) && return 0
  RESTORED=1
  [[ "$PHASE" == "idle" ]] && return 0
  say "restoring llama ($LLAMA_UNIT) [phase=$PHASE rc=$rc]"
  if (( DRY_RUN == 1 )); then say "dry-run: would systemctl start $LLAMA_UNIT"; return 0; fi
  sudo -n systemctl start "$LLAMA_UNIT" || say "WARN: start failed"
  local deadline=$((SECONDS + RESTORE_TIMEOUT))
  while (( SECONDS < deadline )); do
    if llama_health; then
      local nctx
      nctx=$(curl -fsS --max-time 3 "$LLAMA_URL/props" | jq -r '.default_generation_settings.n_ctx // 0')
      say "llama healthy again (n_ctx=$nctx)"
      PHASE="idle"
      return 0
    fi
    sleep 3
  done
  say "ERROR: llama did not become healthy within ${RESTORE_TIMEOUT}s (exit 13)"
  exit 13
}
trap restore EXIT INT TERM

usage() { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-1}"; }

cmd_swap_test() {
  # Prove the risky half of the machine — stop, VRAM release, restore — without
  # needing ComfyUI. This is the one command that really stops the LLM, so it is
  # separate from `run` on purpose.
  exec 9>"$LOCK"
  flock -n 9 || die "a window is already open (lock $LOCK)" 9
  local t0=$SECONDS
  PHASE="drain"
  wait_idle || die "llama still busy after ${DRAIN_TIMEOUT}s" 2
  PHASE="stop"
  sudo -n systemctl stop "$LLAMA_UNIT" || die "could not stop $LLAMA_UNIT" 1
  wait_vram_below "$VRAM_FREE_MIB" || die "VRAM did not fall below ${VRAM_FREE_MIB} MiB" 3
  local released; released=$(vram_used)
  local t_stop=$((SECONDS - t0))
  PHASE="restore"; RESTORED=0
  restore
  printf '{"released_mib":%d,"down_s":%d,"back_s":%d}\n' \
    "$released" "$t_stop" "$((SECONDS - t0))"
}

cmd_status() {
  echo "window lock: $([[ -e $LOCK ]] && echo present || echo absent)"
  echo "llama unit : $(systemctl is-active "$LLAMA_UNIT" 2>/dev/null || echo unknown)"
  echo "llama health: $(llama_health && echo ok || echo unreachable)"
  echo "vram used  : $(vram_used) MiB"
  echo "comfy      : $(comfy_up && echo reachable || echo unreachable)"
  if comfy_up; then
    curl -fsS --max-time 5 "$COMFY_URL/queue" | jq -c '{running:(.queue_running|length), pending:(.queue_pending|length)}' 2>/dev/null || true
  fi
}

render_one() {
  local wf=$1 body pid deadline out
  [[ -r "$wf" ]] || die "cannot read workflow: $wf" 1
  body=$(curl -fsS --max-time 15 -X POST "$COMFY_URL/prompt" \
           -H 'Content-Type: application/json' --data-binary "@$wf") || return 12
  pid=$(printf '%s' "$body" | jq -r '.prompt_id // empty')
  [[ -n "$pid" ]] || { say "no prompt_id in response: ${body:0:200}"; return 12; }
  say "queued $(basename "$wf") as $pid"
  deadline=$((SECONDS + WINDOW_MAX))
  while (( SECONDS < deadline )); do
    out=$(curl -fsS --max-time 10 "$COMFY_URL/history/$pid" 2>/dev/null) || out=''
    if printf '%s' "$out" | jq -e --arg p "$pid" '.[$p].outputs | length > 0' >/dev/null 2>&1; then
      printf '%s' "$out" | jq -r --arg p "$pid" \
        '[.[$p].outputs[]?.images[]?.filename] | join(",")' | sed 's/^/  outputs: /' >&2
      return 0
    fi
    sleep 2
  done
  say "render timed out after ${WINDOW_MAX}s — interrupting"
  curl -fsS -X POST "$COMFY_URL/interrupt" >/dev/null 2>&1 || true
  return 12
}

cmd_run() {
  local workflows=()
  while (( $# )); do
    case "$1" in
      --dry-run) DRY_RUN=1; shift ;;
      *) workflows+=("$1"); shift ;;
    esac
  done
  (( ${#workflows[@]} )) || die "no workflows given" 1

  exec 9>"$LOCK"
  flock -n 9 || die "a window is already open (lock $LOCK)" 9

  # Refuse before touching the LLM if the renderer is not there.
  if (( DRY_RUN == 0 )) && ! comfy_up; then
    die "ComfyUI unreachable at $COMFY_URL — not stopping the LLM for a dead renderer" 11
  fi

  local t0=$SECONDS t_idle t_stop t_render t_free

  PHASE="drain"
  if ! wait_idle; then die "llama still busy after ${DRAIN_TIMEOUT}s" 2; fi
  t_idle=$((SECONDS - t0))

  PHASE="stop"
  if (( DRY_RUN == 1 )); then
    say "dry-run: would stop $LLAMA_UNIT (vram now $(vram_used) MiB)"
  else
    sudo -n systemctl stop "$LLAMA_UNIT" || die "could not stop $LLAMA_UNIT" 1
    wait_vram_below "$VRAM_FREE_MIB" || die "VRAM did not fall below ${VRAM_FREE_MIB} MiB (is another process holding the card?)" 3
    say "card released: $(vram_used) MiB used"
  fi
  t_stop=$((SECONDS - t0))

  PHASE="render"
  local rc=0
  for wf in "${workflows[@]}"; do
    if (( DRY_RUN == 1 )); then say "dry-run: would render $wf"; else render_one "$wf" || rc=12; fi
  done
  t_render=$((SECONDS - t0))
  (( rc == 0 )) || say "WARN: at least one render failed"

  PHASE="free"
  if (( DRY_RUN == 0 )); then
    curl -fsS -X POST "$COMFY_URL/free" -H 'Content-Type: application/json' \
      -d '{"unload_models":true,"free_memory":true}' >/dev/null 2>&1 || true
    if ! wait_vram_below "$VRAM_FREE_MIB"; then
      # torch's caching allocator does not always hand memory back; a restart is the
      # only reliable reset, and starting llama into a fragmented card aborts at load.
      say "VRAM still $(vram_used) MiB after /free — restarting comfyui"
      sudo -n systemctl restart comfyui 2>/dev/null || true
      wait_vram_below "$VRAM_FREE_MIB" || die "VRAM still held after restarting comfyui" 3
    fi
  fi
  t_free=$((SECONDS - t0))

  PHASE="restore"
  RESTORED=0
  restore
  local t_total=$((SECONDS - t0))

  printf '{"idle_s":%d,"stop_s":%d,"render_s":%d,"free_s":%d,"total_s":%d,"jobs":%d,"rc":%d}\n' \
    "$t_idle" "$((t_stop - t_idle))" "$((t_render - t_stop))" "$((t_free - t_render))" \
    "$t_total" "${#workflows[@]}" "$rc"
  exit "$rc"
}

case "${1:-}" in
  run)       shift; cmd_run "$@" ;;
  swap-test) cmd_swap_test ;;
  status)    cmd_status ;;
  -h|--help|help) usage 0 ;;
  *) usage 1 ;;
esac
