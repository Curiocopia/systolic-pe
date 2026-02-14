# pe.py
import os
import signal
import asyncio
from collections import deque
from typing import Optional, Dict, Any, Deque

import httpx
from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel

SHUTDOWN_TOKEN = os.getenv("SHUTDOWN_TOKEN", "")


def env_int(name: str, default: int) -> int:
    v = os.getenv(name)
    if not v:
        return default
    return int(v)


def env_float(name: str, default: float) -> float:
    v = os.getenv(name)
    if not v:
        return default
    return float(v)


def idx_to_ij(idx: int, n: int) -> tuple[int, int]:
    return idx // n, idx % n


def ij_to_idx(i: int, j: int, n: int) -> int:
    return i * n + j


class Token(BaseModel):
    run_id: str
    cycle: int
    value: float


class Tick(BaseModel):
    run_id: str
    cycle: int


app = FastAPI(title="Systolic PE (tick + run_id)")

# -----------------------------
# Config (no hard-coded N limits here; orchestrator controls N anyway)
# -----------------------------
N = env_int("N", 3)

# Indexed Job will set JOB_COMPLETION_INDEX; local runs can set JOB_INDEX
JOB_INDEX = env_int("JOB_COMPLETION_INDEX", env_int("JOB_INDEX", 0))
I, J = idx_to_ij(JOB_INDEX, N)

# Local mode
BASE_URL_TEMPLATE = os.getenv("BASE_URL_TEMPLATE", "")
BASE_PORT = env_int("BASE_PORT", 9000)

# K8s mode
JOB_NAME = os.getenv("JOB_NAME", "systolic-mm")
SVC_NAME = os.getenv("SVC_NAME", "systolic-mm")
NAMESPACE = os.getenv("NAMESPACE", "default")
PORT = env_int("PORT", env_int("UVICORN_PORT", 8000))

# Systolic schedule
TOTAL_CYCLES = env_int("TOTAL_CYCLES", 3 * N - 2)

# Observability / robustness knobs (configurable)
EVENTS_MAXLEN = env_int("EVENTS_MAXLEN", 5000)     # default was 400; too small for longer demos
EVENTS_LIMIT_MAX = env_int("EVENTS_LIMIT_MAX", 20000)

FORWARD_TIMEOUT_S = env_float("FORWARD_TIMEOUT_S", 5.0)  # default was 2.0; can be too tight in k8s
FORWARD_MAX_TRIES = env_int("FORWARD_MAX_TRIES", 12)
FORWARD_BACKOFF_START = env_float("FORWARD_BACKOFF_START", 0.05)
FORWARD_BACKOFF_MAX = env_float("FORWARD_BACKOFF_MAX", 0.5)

_lock = asyncio.Lock()

# run-scoped state
_current_run_id: Optional[str] = None
_acc = 0.0
_done = False
_last_tick = -1
_a_buf: Dict[int, float] = {}
_b_buf: Dict[int, float] = {}

_events: Deque[Dict[str, Any]] = deque(maxlen=EVENTS_MAXLEN)
_evt_seq = 0

_http: Optional[httpx.AsyncClient] = None


def log_event(kind: str, **fields: Any) -> None:
    global _evt_seq
    _evt_seq += 1
    _events.append(
        {"seq": _evt_seq, "kind": kind, "run_id": _current_run_id, "i": I, "j": J, "idx": JOB_INDEX, **fields}
    )


def reset_for_run(run_id: str) -> None:
    global _current_run_id, _acc, _done, _last_tick, _a_buf, _b_buf
    _current_run_id = run_id
    _acc = 0.0
    _done = False
    _last_tick = -1
    _a_buf = {}
    _b_buf = {}
    log_event("reset", note="reset_for_run")


def ensure_run(run_id: str) -> None:
    """
    If this PE has no run yet, adopt run_id.
    If run_id is new, reset state.
    """
    global _current_run_id
    if _current_run_id is None:
        reset_for_run(run_id)
        return
    if run_id != _current_run_id:
        reset_for_run(run_id)


def is_stale(run_id: str) -> bool:
    return _current_run_id is not None and run_id != _current_run_id


def neighbor_base(idx: int) -> str:
    if BASE_URL_TEMPLATE:
        return BASE_URL_TEMPLATE.format(port=BASE_PORT + idx).rstrip("/")
    host = f"{JOB_NAME}-{idx}.{SVC_NAME}.{NAMESPACE}.svc.cluster.local"
    return f"http://{host}:{PORT}"


def east_url() -> Optional[str]:
    if J >= N - 1:
        return None
    return neighbor_base(ij_to_idx(I, J + 1, N))


def south_url() -> Optional[str]:
    if I >= N - 1:
        return None
    return neighbor_base(ij_to_idx(I + 1, J, N))


def _http_client() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(timeout=FORWARD_TIMEOUT_S)
    return _http


async def post_with_retry(url: str, path: str, payload: dict) -> None:
    backoff = FORWARD_BACKOFF_START
    client = _http_client()

    for attempt in range(1, FORWARD_MAX_TRIES + 1):
        try:
            r = await client.post(f"{url}{path}", json=payload)
            if r.status_code >= 400:
                raise RuntimeError(f"HTTP {r.status_code}: {r.text}")
            return
        except Exception as e:
            if attempt == FORWARD_MAX_TRIES:
                log_event("forward_fail", url=url, path=path, payload=payload, err=repr(e))
                raise
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, FORWARD_BACKOFF_MAX)


@app.on_event("shutdown")
async def _shutdown_http_client():
    global _http
    if _http is not None:
        try:
            await _http.aclose()
        finally:
            _http = None


# -----------------------------
# Basic endpoints
# -----------------------------
@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "n": N,
        "job_index": JOB_INDEX,
        "i": I,
        "j": J,
        "port": PORT,
        "total_cycles": TOTAL_CYCLES,
        "run_id": _current_run_id,
        "done": _done,
    }


@app.get("/state")
async def state() -> Dict[str, Any]:
    async with _lock:
        return {
            "n": N,
            "job_index": JOB_INDEX,
            "i": I,
            "j": J,
            "port": PORT,
            "total_cycles": TOTAL_CYCLES,
            "run_id": _current_run_id,
            "last_tick": _last_tick,
            "acc": _acc,
            "done": _done,
            "buffered_a_cycles": sorted(_a_buf.keys()),
            "buffered_b_cycles": sorted(_b_buf.keys()),
            "events": len(_events),
            "events_maxlen": EVENTS_MAXLEN,
        }


@app.get("/events")
async def events(limit: int = 80) -> Dict[str, Any]:
    # Configurable upper bound instead of hard-coded 400
    limit = max(1, min(limit, EVENTS_LIMIT_MAX))
    async with _lock:
        return {"i": I, "j": J, "idx": JOB_INDEX, "run_id": _current_run_id, "events": list(_events)[-limit:]}


@app.get("/result")
async def result(run_id: Optional[str] = None) -> Dict[str, Any]:
    async with _lock:
        if _current_run_id is None:
            raise HTTPException(status_code=409, detail="No run started yet")
        if run_id is not None and run_id != _current_run_id:
            raise HTTPException(status_code=409, detail=f"Run mismatch. current={_current_run_id} requested={run_id}")
        if not _done:
            raise HTTPException(status_code=409, detail="Not done yet")
        return {"run_id": _current_run_id, "i": I, "j": J, "value": _acc}


# -----------------------------
# Ingest endpoints
# -----------------------------
@app.post("/ingest/a")
async def ingest_a(t: Token):
    async with _lock:
        ensure_run(t.run_id)
        if is_stale(t.run_id):
            log_event("ingest_a_ignored", reason="stale_run", cycle=t.cycle, value=t.value, msg_run=t.run_id)
            return {"ok": True, "ignored": "stale_run"}
        if _done:
            log_event("ingest_a_ignored", reason="done", cycle=t.cycle, value=t.value)
            return {"ok": True, "ignored": "done"}

        _a_buf[t.cycle] = t.value
        log_event("ingest_a", cycle=t.cycle, value=t.value)
        return {"ok": True}


@app.post("/ingest/b")
async def ingest_b(t: Token):
    async with _lock:
        ensure_run(t.run_id)
        if is_stale(t.run_id):
            log_event("ingest_b_ignored", reason="stale_run", cycle=t.cycle, value=t.value, msg_run=t.run_id)
            return {"ok": True, "ignored": "stale_run"}
        if _done:
            log_event("ingest_b_ignored", reason="done", cycle=t.cycle, value=t.value)
            return {"ok": True, "ignored": "done"}

        _b_buf[t.cycle] = t.value
        log_event("ingest_b", cycle=t.cycle, value=t.value)
        return {"ok": True}


# -----------------------------
# Tick endpoint (synchronous forward barrier)
# -----------------------------
@app.post("/tick")
async def tick(t: Tick):
    global _acc, _done, _last_tick

    async with _lock:
        ensure_run(t.run_id)
        if is_stale(t.run_id):
            log_event("tick_ignored", reason="stale_run", cycle=t.cycle, msg_run=t.run_id)
            return {"ok": True, "ignored": "stale_run"}

        if _done:
            log_event("tick_ignored", reason="done", cycle=t.cycle)
            return {"ok": True, "ignored": "done"}

        if t.cycle != _last_tick + 1:
            raise HTTPException(
                status_code=409,
                detail=f"Tick out of order: got {t.cycle}, expected {_last_tick + 1}",
            )

        # bubbles: missing inputs are 0.0
        a = _a_buf.pop(t.cycle, 0.0)
        b = _b_buf.pop(t.cycle, 0.0)

        _acc += a * b
        log_event("tick", cycle=t.cycle, a=a, b=b, acc=_acc)

        next_c = t.cycle + 1
        e = east_url()
        s = south_url()

        forward_tasks = []
        if e:
            log_event("forward_a", to="east", cycle=next_c, value=a, url=e)
            forward_tasks.append(post_with_retry(e, "/ingest/a", {"run_id": t.run_id, "cycle": next_c, "value": a}))
        if s:
            log_event("forward_b", to="south", cycle=next_c, value=b, url=s)
            forward_tasks.append(post_with_retry(s, "/ingest/b", {"run_id": t.run_id, "cycle": next_c, "value": b}))

        # Ensure forwarded tokens arrive before tick returns (cycle barrier)
        if forward_tasks:
            await asyncio.gather(*forward_tasks)

        _last_tick = t.cycle
        if _last_tick >= TOTAL_CYCLES - 1:
            _done = True
            log_event("done", acc=_acc)

        return {"ok": True}


# -----------------------------
# Shutdown endpoint (to complete K8s Job)
# -----------------------------
@app.post("/shutdown")
async def shutdown(x_shutdown_token: str | None = Header(default=None)):
    if SHUTDOWN_TOKEN:
        if not x_shutdown_token or x_shutdown_token != SHUTDOWN_TOKEN:
            raise HTTPException(status_code=403, detail="invalid shutdown token")

    async def _die():
        await asyncio.sleep(0.2)
        os.kill(os.getpid(), signal.SIGTERM)

    asyncio.create_task(_die())
    return {"ok": True, "msg": "terminating"}


