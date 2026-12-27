"""
polymarket_event_stream.py — SSE event stream + timeline UI for the polymarket pipeline.

Tails trader/logger stderr logs and polls the DB to emit a structured event
stream (Server-Sent Events). The timeline UI shows every pipeline stage in
real-time: tick → scan → signal → risk → order → fill/miss → exit.

Routes added to dashboard_v3.py:
    /events          → SSE stream (text/event-stream)
    /agent-timeline  → self-contained timeline HTML page

Event types emitted:
    tick      — logger recorded N market prices
    scan      — trader scanned universe
    plan      — brain evaluated a market (ENTER or SKIP)
    order     — maker limit posted (PEND)
    fill      — order filled
    miss      — order expired unfilled
    exit      — position closed (pnl, reason)
    bridge    — copy bridge synced qualified wallets / flow
    mirror    — copymirror opened or closed a position
    error     — any daemon error
    heartbeat — keep-alive (every 10s)
"""

from __future__ import annotations

import json
import re
import time
import threading
from pathlib import Path
from collections import deque

try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

TRADER_LOG = Path("/tmp/scalp_trader.err")
LOGGER_LOG  = Path("/tmp/scalp_logger.err")
BRIDGE_LOG  = Path("/tmp/binary_copy_bridge.err")
MIRROR_LOG  = Path("/tmp/binary_copymirror.err")

# Ring buffer — last 500 events, shared across all SSE connections
_EVENT_BUF: deque[dict] = deque(maxlen=500)
_BUF_LOCK = threading.Lock()
_LISTENERS: list = []  # list of threading.Queue per SSE client
_LISTENER_LOCK = threading.Lock()

_LAST_TRADE_COUNT = 0
_LAST_PLAN_COUNT  = 0
_LAST_MIRROR_COUNT = 0
_LAST_BUS_TS: float = 0.0


# ── log parsers ───────────────────────────────────────────────────────────────

def _ts_now() -> int:
    return int(time.time())


def _parse_trader(line: str) -> dict | None:
    """Parse a scalp_trader.err log line into a structured event."""
    line = line.strip()
    if not line:
        return None
    # strip timestamp prefix: "2026-06-23 04:53:12,090 "
    m = re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+ (.+)$", line)
    body = m.group(1) if m else line

    # PLAN ENTER DOWN Dota 2: OG… @ 0.5 (conv 0.67): esports ...
    if body.startswith("PLAN ENTER"):
        pm = re.match(r"PLAN ENTER (\w+) (.+?) @ ([\d.]+) \(conv ([\d.]+)\): (.+)$", body)
        if pm:
            return {"type": "plan", "decision": "ENTER",
                    "direction": pm.group(1),
                    "market": pm.group(2).strip("…").strip(),
                    "mid": float(pm.group(3)),
                    "conviction": float(pm.group(4)),
                    "rationale": pm.group(5),
                    "ts": _ts_now()}
        return {"type": "plan", "decision": "ENTER", "raw": body, "ts": _ts_now()}

    # PLAN SKIP ...
    if body.startswith("PLAN SKIP"):
        pm = re.match(r"PLAN SKIP (.+?) — (.+)$", body)
        if pm:
            return {"type": "plan", "decision": "SKIP",
                    "market": pm.group(1),
                    "reason": pm.group(2),
                    "ts": _ts_now()}
        return {"type": "plan", "decision": "SKIP", "raw": body, "ts": _ts_now()}

    # PEND  Market/tf DIR limit=X [strat] conv=Y
    if body.startswith("PEND "):
        pm = re.match(r"PEND\s+(.+?)/(\w+) (\w+) limit=([\d.]+) \[(.+?)\] conv=([\d.]+)", body)
        if pm:
            return {"type": "order",
                    "market": pm.group(1),
                    "tf": pm.group(2),
                    "direction": pm.group(3),
                    "limit": float(pm.group(4)),
                    "strat": pm.group(5),
                    "conviction": float(pm.group(6)),
                    "ts": _ts_now()}
        return {"type": "order", "raw": body, "ts": _ts_now()}

    # MISS  Market/tf DIR limit=X never filled (Ns)
    if body.startswith("MISS "):
        pm = re.match(r"MISS\s+(.+?)/(\w+) (\w+) limit=([\d.]+) never filled \((\d+)s\)", body)
        if pm:
            return {"type": "miss",
                    "market": pm.group(1),
                    "direction": pm.group(3),
                    "limit": float(pm.group(4)),
                    "held_s": int(pm.group(5)),
                    "ts": _ts_now()}
        return {"type": "miss", "raw": body, "ts": _ts_now()}

    # EXIT market/tf DIR @ px (reason) pnl=$X
    if body.startswith("EXIT "):
        pm = re.match(r"EXIT\s+(.+?)/(\w+) (\w+) @ ([\d.]+) \((.+?)\) pnl=\$([-\d.]+)", body)
        if pm:
            return {"type": "exit",
                    "market": pm.group(1),
                    "direction": pm.group(3),
                    "exit_px": float(pm.group(4)),
                    "reason": pm.group(5),
                    "pnl": float(pm.group(6)),
                    "ts": _ts_now()}
        return {"type": "exit", "raw": body, "ts": _ts_now()}

    # FILL  ...
    if body.startswith("FILL "):
        return {"type": "fill", "raw": body, "ts": _ts_now()}

    # SKIP  Market ...
    if body.startswith("SKIP "):
        pm = re.match(r"SKIP\s+(.+?) — (.+)$", body)
        if pm:
            return {"type": "skip", "market": pm.group(1), "reason": pm.group(2), "ts": _ts_now()}
        return {"type": "skip", "raw": body, "ts": _ts_now()}

    # RISK HALT
    if "RISK HALT" in body:
        return {"type": "error", "level": "risk", "msg": body, "ts": _ts_now()}

    # loop error
    if "loop error" in body or "ERROR" in body.upper():
        return {"type": "error", "level": "error", "msg": body, "ts": _ts_now()}

    return None


def _parse_logger(line: str) -> dict | None:
    line = line.strip()
    if not line:
        return None
    m = re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+ (.+)$", line)
    body = m.group(1) if m else line

    # logged 46 market prices
    pm = re.match(r"logged (\d+) market prices", body)
    if pm:
        return {"type": "tick", "n": int(pm.group(1)), "ts": _ts_now()}

    # scanned universe: 40 liquid markets
    pm = re.match(r"scanned universe: (\d+) liquid markets", body)
    if pm:
        return {"type": "scan", "n": int(pm.group(1)), "ts": _ts_now()}

    if "scan failed" in body or "log error" in body:
        return {"type": "error", "level": "warn", "msg": body, "ts": _ts_now()}

    return None


# ── file tail tracker ─────────────────────────────────────────────────────────

class _FileTail:
    def __init__(self, path: Path, parser):
        self.path = path
        self.parser = parser
        self._pos = 0
        # Start at end of file (don't replay old history)
        try:
            self._pos = path.stat().st_size
        except Exception:
            self._pos = 0

    def read_new(self) -> list[dict]:
        try:
            size = self.path.stat().st_size
        except Exception:
            return []
        if size < self._pos:
            self._pos = 0  # file was truncated/rotated
        if size == self._pos:
            return []
        events = []
        try:
            with open(self.path, "rb") as f:
                f.seek(self._pos)
                data = f.read(size - self._pos).decode("utf-8", "ignore")
            self._pos = size
            for line in data.splitlines():
                ev = self.parser(line)
                if ev:
                    events.append(ev)
        except Exception:
            pass
        return events


# ── DB poller ─────────────────────────────────────────────────────────────────

def _poll_db() -> list[dict]:
    """Emit events for new DB rows since last check."""
    global _LAST_TRADE_COUNT, _LAST_PLAN_COUNT, _LAST_MIRROR_COUNT
    events = []
    try:
        trades = db.trades(limit=500)
        if len(trades) > _LAST_TRADE_COUNT:
            for t in trades[_LAST_TRADE_COUNT:]:
                events.append({
                    "type": "exit",
                    "market": (t.get("asset") or t.get("cid", ""))[:40],
                    "direction": t.get("direction", ""),
                    "exit_px": t.get("exit_px"),
                    "reason": t.get("exit_reason", ""),
                    "pnl": t.get("pnl", 0),
                    "fill": t.get("fill", ""),
                    "ts": int(t.get("exit_ts") or time.time()),
                    "source": "db",
                })
            _LAST_TRADE_COUNT = len(trades)
    except Exception:
        pass

    try:
        plans = db.plans(limit=500)
        if len(plans) > _LAST_PLAN_COUNT:
            for p in plans[_LAST_PLAN_COUNT:]:
                events.append({
                    "type": "plan",
                    "decision": p.get("decision", ""),
                    "market": p.get("market", p.get("condition_id", ""))[:40],
                    "conviction": p.get("conviction"),
                    "rationale": p.get("rationale", ""),
                    "ts": int(p.get("ts") or time.time()),
                    "source": "db",
                })
            _LAST_PLAN_COUNT = len(plans)
    except Exception:
        pass

    try:
        cm_trades = db.log_read("copymirror_trades", 500)
        if len(cm_trades) > _LAST_MIRROR_COUNT:
            for t in cm_trades[_LAST_MIRROR_COUNT:]:
                events.append({
                    "type": "mirror",
                    "subtype": "exit",
                    "wallet": (t.get("wallet") or "")[:12],
                    "pnl": t.get("pnl", 0),
                    "reason": t.get("exit_reason", ""),
                    "ts": int(t.get("exit_ts") or time.time()),
                })
            _LAST_MIRROR_COUNT = len(cm_trades)
    except Exception:
        pass

    return events


def _poll_bus() -> list[dict]:
    """Poll the agent bus for new messages — runs EVERY pump tick (≈0.5s) so
    internal execution events reach the dashboard near-instantly, not on the 5s
    DB-poll cadence. Cheap: bus_since is ts-indexed and only reads the tail."""
    global _LAST_BUS_TS
    events: list[dict] = []
    try:
        from . import polymarket_mas as mas
    except ImportError:
        try:
            from agents.polymarket import polymarket_mas as mas
        except Exception:
            return events

    try:
        # first poll: skip backlog, start ~30s ago (avoid replaying old storm)
        if _LAST_BUS_TS == 0.0:
            _LAST_BUS_TS = time.time() - 30
        bus_msgs = mas.bus_since(_LAST_BUS_TS)
        for m in bus_msgs:
            mts = m.get("ts", 0)
            if mts > _LAST_BUS_TS:
                _LAST_BUS_TS = mts
            mtype = m.get("type", "")
            frm   = m.get("from", "")
            to    = m.get("to", "")
            p     = m.get("payload", {})
            if frm == "test":
                continue
            # self-action (to='log') → narrated execution event, not A→B routing
            if to == "log" or mtype == "action":
                events.append({
                    "type": "action",
                    "agent": frm,
                    "action": p.get("action", mtype),
                    "detail": p.get("detail", ""),
                    "level": p.get("level", ""),
                    "ts": int(mts or time.time()),
                })
            else:
                # inter-agent message: A → B
                events.append({
                    "type": "agentmsg",
                    "from_agent": frm,
                    "to_agent": to,
                    "msg_type": mtype,
                    "summary": _bus_summary(mtype, p),
                    "ts": int(mts or time.time()),
                })
    except Exception:
        pass

    return events


def _bus_summary(mtype: str, p: dict) -> str:
    """One-line human summary of a bus message payload."""
    if mtype == "tick":
        return f"{p.get('n_logged', 0)} markets logged"
    if mtype == "signal":
        return f"{p.get('direction','')} {p.get('title','')[:40]}"
    if mtype == "risk_check":
        s = p.get("signal", {})
        return f"check {s.get('title','')[:40]}"
    if mtype in ("risk_approved", "risk_rejected"):
        return (f"equity ${p.get('equity',0):.0f} · exp ${p.get('exposure',0):.0f} "
                f"· open {p.get('n_open',0)}" +
                (f" · {p.get('reason')}" if p.get("reason") else ""))
    if mtype == "enter":
        s = p.get("signal", {})
        return f"{s.get('direction','')} {s.get('title','')[:40]}"
    if mtype in ("order_posted",):
        return f"{p.get('direction','')} {p.get('title','')[:35]} limit={p.get('limit')}"
    if mtype == "order_rejected":
        return f"{p.get('reason','')} {p.get('cid','')[:20]}"
    if mtype == "risk_halt":
        return f"HALT {p.get('reason','')}"
    if mtype == "wallets_qualified":
        return f"{p.get('n',0)} wallets, {p.get('flow_tokens',0)} tokens"
    if mtype == "mirror_state":
        return f"open {p.get('open',0)} · qualified {p.get('qualified',0)}"
    if mtype == "strategy_review":
        return f"{p.get('status','')} ({p.get('n_trades',0)} trades)"
    if mtype == "exit":
        return f"pnl ${p.get('pnl',0):.3f} ({p.get('reason','')})"
    return mtype


# ── background pump ───────────────────────────────────────────────────────────

def _pump():
    """Background thread: tail logs + poll DB → push events to all listeners."""
    tails = [
        _FileTail(TRADER_LOG,  _parse_trader),
        _FileTail(LOGGER_LOG,  _parse_logger),
    ]
    last_hb = 0.0
    last_db_poll = 0.0

    while True:
        now = time.time()
        new_events: list[dict] = []

        # tail log files
        for t in tails:
            new_events.extend(t.read_new())

        # poll agent bus EVERY tick — internal actions reach UI immediately
        new_events.extend(_poll_bus())

        # poll heavier DB tables (trades/plans/mirror) every 5s
        if now - last_db_poll >= 5:
            new_events.extend(_poll_db())
            last_db_poll = now

        # heartbeat every 10s
        if now - last_hb >= 10:
            new_events.append({"type": "heartbeat", "ts": int(now)})
            last_hb = now

        if new_events:
            with _BUF_LOCK:
                for ev in new_events:
                    _EVENT_BUF.append(ev)
            with _LISTENER_LOCK:
                for q in _LISTENERS:
                    for ev in new_events:
                        try:
                            q.put_nowait(ev)
                        except Exception:
                            pass

        time.sleep(0.5)


_pump_started = False
_pump_lock = threading.Lock()


def ensure_pump():
    global _pump_started
    with _pump_lock:
        if not _pump_started:
            t = threading.Thread(target=_pump, daemon=True)
            t.start()
            _pump_started = True


# ── SSE generator ─────────────────────────────────────────────────────────────

def sse_stream(wfile, since_idx: int = 0):
    """Write SSE events to wfile. Blocks until client disconnects."""
    import queue as qmod

    ensure_pump()
    q: qmod.Queue = qmod.Queue(maxsize=200)

    # replay buffer
    with _BUF_LOCK:
        buf_snapshot = list(_EVENT_BUF)

    with _LISTENER_LOCK:
        _LISTENERS.append(q)

    try:
        # send buffered history first
        for ev in buf_snapshot:
            data = f"data: {json.dumps(ev)}\n\n".encode()
            wfile.write(data)
        wfile.flush()

        # stream live events
        while True:
            try:
                ev = q.get(timeout=15)
                data = f"data: {json.dumps(ev)}\n\n".encode()
                wfile.write(data)
                wfile.flush()
            except Exception:
                # timeout → send comment to keep connection alive
                wfile.write(b": keepalive\n\n")
                wfile.flush()
    except (BrokenPipeError, ConnectionResetError, OSError):
        pass
    finally:
        with _LISTENER_LOCK:
            try:
                _LISTENERS.remove(q)
            except ValueError:
                pass


# ── timeline HTML ─────────────────────────────────────────────────────────────

def render_timeline() -> str:
    ensure_pump()
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>BinaryTrade — Event Timeline</title>
<style>
  :root {
    --bg: #0d0f14; --bg2: #141720; --bg3: #1c2030; --border: #2a2f45;
    --text: #c8d0e0; --dim: #6b7394;
    --green: #3ddc84; --red: #ff4d6d; --yellow: #f0a500;
    --blue: #4d9fff; --purple: #9d78ff; --teal: #2fd4c8; --orange: #ff8c42;
    --font: 'JetBrains Mono','Fira Code','Consolas',monospace;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: var(--bg); color: var(--text); font-family: var(--font);
         font-size: 12px; line-height: 1.5; display: flex; flex-direction: column;
         height: 100vh; overflow: hidden; }

  /* ── header ── */
  header { padding: 10px 16px; background: var(--bg2); border-bottom: 1px solid var(--border);
            display: flex; align-items: center; gap: 12px; flex-shrink: 0; }
  header h1 { font-size: 13px; font-weight: 700; color: #fff; }
  .hstat { font-size: 10px; color: var(--dim); margin-left: 8px; }
  .hstat span { color: var(--text); }
  #conn-dot { width: 7px; height: 7px; border-radius: 50%; background: var(--red);
               transition: background 0.3s; }
  #conn-dot.ok { background: var(--green); animation: pulse 2s infinite; }
  @keyframes pulse { 0%,100%{opacity:1}50%{opacity:.4} }
  #auto-scroll { margin-left: auto; font-size: 10px; cursor: pointer;
                  padding: 3px 8px; border-radius: 4px;
                  background: var(--bg3); border: 1px solid var(--border);
                  color: var(--dim); user-select: none; }
  #auto-scroll.on { color: var(--green); border-color: var(--green); }
  #event-count { font-size: 10px; color: var(--dim); }

  /* ── team boxes ── */
  .team-box { border: 1px solid var(--border); border-radius: 7px; padding: 4px 8px 6px;
              background: rgba(255,255,255,0.015); }
  .team-box.healthy { border-color: #3ddc8455; }
  .team-box.degraded { border-color: var(--red); box-shadow: 0 0 6px #ff404033; }
  .team-hdr { font-size: 8px; color: var(--dim); text-transform: uppercase;
              letter-spacing: .08em; margin-bottom: 4px; font-weight: 700; }
  .team-stat { color: var(--green); font-weight: 700; margin-left: 3px; }
  .team-stat.bad { color: var(--red); }
  .team-row { display: flex; align-items: center; gap: 4px; }

  /* ── agent topology ── */
  .a-node { display: flex; flex-direction: column; align-items: center; cursor: pointer; }
  .a-box  { padding: 3px 10px; border-radius: 5px; font-size: 10px; font-weight: 700;
             border: 1px solid; white-space: nowrap; transition: all 0.25s; }
  .a-box.dim    { border-color: var(--border); color: var(--dim); background: var(--bg3); }
  .a-box.ok     { border-color: var(--green); color: var(--green); background: #0d2a18; }
  .a-box.active { border-color: var(--yellow); color: #fff; background: #2a1f00;
                   box-shadow: 0 0 8px var(--yellow); }
  .a-box.error  { border-color: var(--red); color: var(--red); background: #2a0d0d; }
  .a-box.selected { outline: 2px solid var(--blue); outline-offset: 2px; }
  .a-sub { font-size: 8px; color: var(--dim); margin-top: 2px; text-align: center; }
  .a-arr { color: var(--border); font-size: 12px; margin: 0 3px; padding-bottom: 12px; }

  /* ── agent tag on events ── */
  .ev-agent { font-size: 9px; padding: 1px 5px; border-radius: 3px;
               background: var(--bg3); border: 1px solid var(--border);
               color: var(--dim); white-space: nowrap; min-width: 50px; text-align: center; }
  .ag-orchestrator { color: var(--yellow);  border-color: #f0a50055; }
  .ag-marketdata   { color: var(--teal);    border-color: #2fd4c855; }
  .ag-scanner      { color: #5fb3ff;        border-color: #5fb3ff55; }
  .ag-signal       { color: var(--green);   border-color: #3ddc8455; }
  .ag-risk         { color: #ff8c42;        border-color: #ff8c4255; }
  .ag-execution    { color: var(--blue);    border-color: #4d9fff55; }
  .ag-position     { color: #9fd4ff;        border-color: #9fd4ff55; }
  .ag-copyscout    { color: #c8a0ff;        border-color: #c8a0ff55; }
  .ag-copytrader   { color: var(--purple);  border-color: #9d78ff55; }
  .ag-perp         { color: var(--teal);    border-color: #2fd4c855; }
  .ag-strategy     { color: #ffd700;        border-color: #ffd70055; }
  .ag-health       { color: #ff6b9d;        border-color: #ff6b9d55; }
  .ag-broadcast    { color: var(--dim);     border-color: var(--border); }

  /* ── agent-to-agent message row ── */
  .ev.agentmsg { border-left: 2px solid var(--blue); background: #0c1420; }
  .msg-route { display: flex; align-items: center; gap: 6px; min-width: 230px; }
  .msg-arrow { color: var(--blue); font-weight: 700; font-size: 13px;
               animation: none; }
  .msg-type  { color: var(--yellow); font-weight: 700; font-size: 11px;
               text-transform: uppercase; letter-spacing: .03em; }
  .a-arr.arr-flash { color: var(--yellow); text-shadow: 0 0 8px var(--yellow);
                     transition: all .1s; }

  /* ── internal action (self-narration) row ── */
  .ev.action { border-left: 2px solid #2a3646; opacity: .92; }
  .ev.action.error { border-left-color: var(--red); }
  .act-kind   { color: var(--teal); font-weight: 700; font-size: 11px; }
  .act-detail { color: #8595a8; font-size: 11px; }

  /* keep p-* for legacy stage ref in JS */
  .p-sub { font-size: 8px; color: var(--dim); margin-top: 2px; }
  .p-arr { color: var(--border); font-size: 14px; margin: 0 1px; padding-bottom: 14px; }

  /* ── timeline feed ── */
  #feed { flex: 1; overflow-y: auto; padding: 8px 16px; display: flex;
           flex-direction: column; gap: 3px; }

  .ev { display: flex; align-items: flex-start; gap: 10px; padding: 5px 8px;
         border-radius: 6px; background: var(--bg2); border-left: 3px solid var(--border);
         animation: slidein 0.2s ease; transition: opacity 0.3s; }
  @keyframes slidein { from { opacity: 0; transform: translateY(-4px); } to { opacity: 1; transform: none; } }
  .ev.tick    { border-left-color: var(--dim); }
  .ev.scan    { border-left-color: var(--teal); }
  .ev.plan-enter { border-left-color: var(--green); background: #0d2318; }
  .ev.plan-skip  { border-left-color: var(--dim); opacity: 0.55; }
  .ev.order   { border-left-color: var(--yellow); background: #221a00; }
  .ev.fill    { border-left-color: var(--blue); background: #0d1e35; }
  .ev.miss    { border-left-color: var(--red); opacity: 0.7; }
  .ev.exit-win  { border-left-color: var(--green); background: #0d2318; }
  .ev.exit-loss { border-left-color: var(--red); background: #2a0d0d; }
  .ev.mirror  { border-left-color: var(--purple); background: #1a0f35; }
  .ev.error   { border-left-color: var(--red); background: #2a0d0d; }
  .ev.heartbeat { display: none; }

  .ev-time { font-size: 9px; color: var(--dim); white-space: nowrap; min-width: 60px; margin-top: 1px; }
  .ev-stage { font-size: 9px; font-weight: 700; min-width: 56px; white-space: nowrap;
               padding: 1px 5px; border-radius: 3px; background: var(--bg3); text-align: center; }
  .ev-body { flex: 1; }
  .ev-title { font-size: 11px; font-weight: 600; }
  .ev-detail { font-size: 10px; color: var(--dim); margin-top: 1px; }

  /* stage label colors */
  .stage-logger  { color: var(--teal); }
  .stage-scanner { color: var(--teal); }
  .stage-signal  { color: var(--green); }
  .stage-skip    { color: var(--dim); }
  .stage-risk    { color: var(--yellow); }
  .stage-order   { color: var(--yellow); }
  .stage-fill    { color: var(--blue); }
  .stage-miss    { color: var(--red); }
  .stage-exit    { color: var(--blue); }
  .stage-mirror  { color: var(--purple); }
  .stage-error   { color: var(--red); }

  .up   { color: var(--green); }
  .down { color: var(--red); }
  .pnl-pos { color: var(--green); font-weight: 700; }
  .pnl-neg { color: var(--red); font-weight: 700; }

  /* filter bar */
  .filters { display: flex; gap: 6px; padding: 6px 16px;
              background: var(--bg2); border-bottom: 1px solid var(--border);
              flex-shrink: 0; flex-wrap: wrap; }
  .filt { font-size: 10px; padding: 2px 8px; border-radius: 12px; cursor: pointer;
           border: 1px solid var(--border); color: var(--dim); user-select: none;
           transition: all 0.15s; }
  .filt.on { color: var(--text); border-color: var(--text); background: var(--bg3); }
  .filt.on.f-tick    { color: var(--teal);   border-color: var(--teal); }
  .filt.on.f-signal  { color: var(--green);  border-color: var(--green); }
  .filt.on.f-order   { color: var(--yellow); border-color: var(--yellow); }
  .filt.on.f-exit    { color: var(--blue);   border-color: var(--blue); }
  .filt.on.f-skip    { color: var(--dim);    border-color: var(--border); }
  .filt.on.f-mirror  { color: var(--purple); border-color: var(--purple); }
  .filt.on.f-error   { color: var(--red);    border-color: var(--red); }
</style>
</head>
<body>

<header>
  <div id="conn-dot"></div>
  <h1>⬡ BinaryTrade — Signal Pipeline Timeline</h1>
  <div class="hstat">Events: <span id="h-total">0</span></div>
  <div class="hstat">Signals: <span id="h-signals">0</span></div>
  <div class="hstat">Orders: <span id="h-orders">0</span></div>
  <div class="hstat">Exits: <span id="h-exits">0</span></div>
  <div id="auto-scroll" class="on" onclick="toggleScroll()">⬇ Auto-scroll ON</div>
</header>

<!-- Agent topology, grouped by team -->
<div style="background:var(--bg2);border-bottom:1px solid var(--border);padding:8px 16px;flex-shrink:0">
  <div style="display:flex;align-items:flex-start;gap:10px;flex-wrap:wrap">

    <div class="team-box" id="team-command" data-team="command">
      <div class="team-hdr">🎖 COMMAND <span class="team-stat" id="ts-command"></span></div>
      <div class="team-row">
        <div class="a-node" id="a-orchestrator" onclick="filterAgent('orchestrator')">
          <div class="a-box dim">🎯 Orchestr ★</div><div class="a-sub" id="as-orchestrator">—</div>
        </div>
      </div>
    </div>

    <div class="team-box" id="team-market" data-team="market">
      <div class="team-hdr">📡 MARKET <span class="team-stat" id="ts-market"></span></div>
      <div class="team-row">
        <div class="a-node" id="a-scanner" onclick="filterAgent('scanner')">
          <div class="a-box dim">🔭 Scanner ★</div><div class="a-sub" id="as-scanner">60s</div>
        </div>
        <div class="a-node" id="a-marketdata" onclick="filterAgent('marketdata')">
          <div class="a-box dim">📡 Data</div><div class="a-sub" id="as-marketdata">20s</div>
        </div>
      </div>
    </div>

    <div class="team-box" id="team-scalp" data-team="scalp">
      <div class="team-hdr">📈 SCALP <span class="team-stat" id="ts-scalp"></span></div>
      <div class="team-row">
        <div class="a-node" id="a-signal" onclick="filterAgent('signal')">
          <div class="a-box dim">⚡ Signal</div><div class="a-sub" id="as-signal">k=2</div>
        </div>
        <div class="a-arr">→</div>
        <div class="a-node" id="a-execution" onclick="filterAgent('execution')">
          <div class="a-box dim">▶ Exec ★</div><div class="a-sub" id="as-execution">—</div>
        </div>
        <div class="a-arr">·</div>
        <div class="a-node" id="a-position" onclick="filterAgent('position')">
          <div class="a-box dim">📊 Position</div><div class="a-sub" id="as-position">—</div>
        </div>
      </div>
    </div>

    <div class="team-box" id="team-copy" data-team="copy">
      <div class="team-hdr">🪞 COPY <span class="team-stat" id="ts-copy"></span></div>
      <div class="team-row">
        <div class="a-node" id="a-copyscout" onclick="filterAgent('copyscout')">
          <div class="a-box dim">🔍 Scout</div><div class="a-sub" id="as-copyscout">—</div>
        </div>
        <div class="a-arr">→</div>
        <div class="a-node" id="a-copytrader" onclick="filterAgent('copytrader')">
          <div class="a-box dim">🪞 Mirror ★</div><div class="a-sub" id="as-copytrader">—</div>
        </div>
      </div>
    </div>

    <div class="team-box" id="team-ops" data-team="ops">
      <div class="team-hdr">🛡 OPS <span class="team-stat" id="ts-ops"></span></div>
      <div class="team-row">
        <div class="a-node" id="a-risk" onclick="filterAgent('risk')">
          <div class="a-box dim">🛡 Risk ★</div><div class="a-sub" id="as-risk">—</div>
        </div>
        <div class="a-node" id="a-health" onclick="filterAgent('health')">
          <div class="a-box dim">❤ Health</div><div class="a-sub" id="as-health">30s</div>
        </div>
      </div>
    </div>

    <div class="team-box" id="team-research" data-team="research">
      <div class="team-hdr">🧠 RESEARCH <span class="team-stat" id="ts-research"></span></div>
      <div class="team-row">
        <div class="a-node" id="a-strategy" onclick="filterAgent('strategy')">
          <div class="a-box dim">🧠 Strategy ★</div><div class="a-sub" id="as-strategy">1h</div>
        </div>
      </div>
    </div>

    <span id="mas-status" style="margin-left:auto;font-size:10px;color:var(--dim)">MAS not running — events from daemons</span>
  </div>
</div>

<!-- Filters -->
<div class="filters">
  <span style="font-size:10px;color:var(--dim);line-height:22px">Show:</span>
  <div class="filt f-agentmsg on" onclick="toggleFilter('agentmsg')" data-type="agentmsg">💬 Agent Msgs</div>
  <div class="filt f-action on" onclick="toggleFilter('action')" data-type="action">⚙ Actions</div>
  <div class="filt f-tick on"  onclick="toggleFilter('tick')"  data-type="tick">📡 Tick</div>
  <div class="filt f-signal on" onclick="toggleFilter('signal')" data-type="signal">⚡ Signal</div>
  <div class="filt f-order on"  onclick="toggleFilter('order')" data-type="order">📋 Order</div>
  <div class="filt f-exit on"   onclick="toggleFilter('exit')"  data-type="exit">💰 Exit</div>
  <div class="filt f-skip on"   onclick="toggleFilter('skip')"  data-type="skip">⛔ Skip</div>
  <div class="filt f-mirror on" onclick="toggleFilter('mirror')" data-type="mirror">🪞 Mirror</div>
  <div class="filt f-error on"  onclick="toggleFilter('error')" data-type="error">🔴 Error</div>
</div>

<div id="feed"></div>

<script>
let autoScroll = true;
let totalEvents = 0, signalCount = 0, orderCount = 0, exitCount = 0;
let filters = new Set(['agentmsg','tick','signal','order','exit','skip','mirror','error']);
let agentFilter = null;  // null = all, string = filter to this agent
let es = null;

const AGENT_NAMES = ['orchestrator','marketdata','scanner','signal','risk','execution','position','copyscout','copytrader','strategy','health'];

function filterAgent(name) {
  agentFilter = agentFilter === name ? null : name;
  AGENT_NAMES.forEach(n => {
    const box = document.querySelector(`#a-${n} .a-box`);
    if (box) box.classList.toggle('selected', agentFilter === n);
  });
  document.querySelectorAll('.ev').forEach(el => {
    const ag = el.dataset.agent;
    el.style.display = (!agentFilter || ag === agentFilter) ? '' : 'none';
  });
}

// Poll agent registry every 5s
async function pollRegistry() {
  try {
    const r = await fetch('/api/live');
    if (!r.ok) return;
    const d = await r.json();
    const reg = d.agent_registry || {};
    const now = Math.floor(Date.now()/1000);
    let aliveCount = 0;
    AGENT_NAMES.forEach(name => {
      const box = document.querySelector(`#a-${name} .a-box`);
      const sub = document.getElementById(`as-${name}`);
      if (!box) return;
      const s = reg[name];
      if (s) {
        const age = now - (s.ts || 0);
        const maxAge = name === 'strategy' ? 7200 : 120;
        const alive = age < maxAge;
        box.className = 'a-box ' + (alive ? (s.status === 'error' ? 'error' : 'ok') : 'dim');
        if (sub) {
          const cyc = s.cycle != null ? `c${s.cycle}` : '';
          const ageStr = age < 60 ? age+'s' : Math.floor(age/60)+'m';
          sub.textContent = `${alive ? '●' : '○'} ${ageStr} ${cyc}`;
        }
        if (alive && s.status === 'ok') aliveCount++;
      } else {
        box.className = 'a-box dim';
        if (sub) sub.textContent = 'off';
      }
    });
    // ── team rollups ──
    const teams = d.mas_teams || {};
    Object.keys(teams).forEach(tn => {
      const t = teams[tn];
      const box = document.getElementById(`team-${tn}`);
      const stat = document.getElementById(`ts-${tn}`);
      if (box) box.className = 'team-box ' + (t.healthy ? 'healthy' : 'degraded');
      if (stat) {
        let txt = `${t.n_ok}/${(t.members||[]).length}`;
        if (t.pnl != null) txt += ` $${t.pnl}`;
        if (t.risk_halted) txt += ` ⛔`;
        stat.textContent = txt;
        stat.className = 'team-stat' + ((!t.healthy || t.risk_halted) ? ' bad' : '');
      }
    });
    const st = document.getElementById('mas-status');
    if (st) {
      if (Object.keys(reg).length > 0) {
        const nT = Object.keys(teams).length;
        const okT = Object.values(teams).filter(t=>t.healthy).length;
        st.textContent = `MAS: ${aliveCount}/${AGENT_NAMES.length} agents · ${okT}/${nT} teams`;
        st.style.color = aliveCount >= 8 ? 'var(--green)' : 'var(--yellow)';
      } else {
        st.textContent = 'MAS not running — events from daemons';
        st.style.color = 'var(--dim)';
      }
    }
  } catch(e) {}
}
setInterval(pollRegistry, 5000);
pollRegistry();

function toggleScroll() {
  autoScroll = !autoScroll;
  const el = document.getElementById('auto-scroll');
  el.textContent = autoScroll ? '⬇ Auto-scroll ON' : '⏸ Auto-scroll OFF';
  el.className = autoScroll ? 'on' : '';
}

function toggleFilter(type) {
  const el = document.querySelector(`.filt[data-type="${type}"]`);
  if (filters.has(type)) {
    filters.delete(type);
    el.classList.remove('on');
  } else {
    filters.add(type);
    el.classList.add('on');
  }
  // update visibility of existing events
  document.querySelectorAll(`.ev[data-ftype="${type}"]`).forEach(e => {
    e.style.display = filters.has(type) ? '' : 'none';
  });
}

function fmtTime(ts) {
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString('en-US', {hour12: false, hour:'2-digit', minute:'2-digit', second:'2-digit'});
}

function pulseStage(id, ms=800) {
  const el = document.getElementById(id);
  if (!el) return;
  el.classList.remove('dim', 'ok');
  el.classList.add('active');
  setTimeout(() => { el.classList.remove('active'); el.classList.add('ok'); }, ms);
}

function pulseAgent(name, ms=600) {
  const box = document.querySelector(`#a-${name} .a-box`);
  if (!box) return;
  const prev = box.className;
  box.classList.add('active');
  setTimeout(() => { box.className = prev.replace(' active','') + ' ok'; }, ms);
}

// flash the arrow(s) in the topology bar between two agents
function flashLink(from, to) {
  document.querySelectorAll('.a-arr').forEach(a => {
    a.classList.add('arr-flash');
    setTimeout(() => a.classList.remove('arr-flash'), 500);
  });
}

const AGENT_ICON = {orchestrator:'🎯',data:'📡',signal:'⚡',risk:'🛡',
                    scalp:'📈',copy:'🪞',perp:'⚡',strategy:'🧠'};

function makeEv(ev) {
  const t = ev.type;
  const fromAgent = ev.from_agent || ev.agent || '';

  // ── internal self-action (narrated execution event) ──────────────────────
  if (t === 'action') {
    const ag = ev.agent || '?';
    if (!filters.has('action')) return null;
    if (agentFilter && ag !== agentFilter) return null;
    pulseAgent(ag, 350);
    const isErr = ev.level === 'error';
    const icon = AGENT_ICON[ag] || '';
    const el = document.createElement('div');
    el.className = 'ev action' + (isErr ? ' error' : '');
    el.dataset.ftype = 'action';
    el.dataset.agent = ag;
    el.innerHTML = `
      <div class="ev-time">${fmtTime(ev.ts)}</div>
      <div class="ev-agent ag-${ag}">${icon} ${ag}</div>
      <div class="ev-body">
        <div class="ev-title"><span class="act-kind">${ev.action||''}</span>
          <span class="act-detail">${ev.detail||''}</span></div>
      </div>`;
    return el;
  }

  // ── explicit agent-to-agent message ──────────────────────────────────────
  if (t === 'agentmsg') {
    const from = ev.from_agent || '?';
    const to   = ev.to_agent || '?';
    const mt   = ev.msg_type || '';
    if (!filters.has('agentmsg')) return null;
    if (agentFilter && from !== agentFilter && to !== agentFilter) return null;

    // animate sender + receiver, and the link between them
    pulseAgent(from, 700);
    if (to !== 'broadcast') pulseAgent(to, 700);
    flashLink(from, to);

    const fIcon = AGENT_ICON[from] || '';
    const tIcon = to === 'broadcast' ? '📢' : (AGENT_ICON[to] || '');
    const toLabel = to === 'broadcast' ? 'all' : to;
    const el = document.createElement('div');
    el.className = 'ev agentmsg';
    el.dataset.ftype = 'agentmsg';
    el.dataset.agent = from;
    el.innerHTML = `
      <div class="ev-time">${fmtTime(ev.ts)}</div>
      <div class="msg-route">
        <span class="ev-agent ag-${from}">${fIcon} ${from}</span>
        <span class="msg-arrow">→</span>
        <span class="ev-agent ag-${to}">${tIcon} ${toLabel}</span>
      </div>
      <div class="ev-body">
        <div class="ev-title"><span class="msg-type">${mt}</span> ${ev.summary || ''}</div>
      </div>`;
    return el;
  }

  let cls = 'ev ' + t;
  let stage = '';
  let stageClass = '';
  let title = '';
  let detail = '';
  let ftype = t;

  if (t === 'tick') {
    cls = 'ev tick';
    stage = 'LOGGER'; stageClass = 'stage-logger';
    title = `Tick — ${ev.n} markets logged`;
    detail = '';
    pulseAgent('marketdata', 600);
  }
  else if (t === 'scan') {
    cls = 'ev scan';
    stage = 'SCANNER'; stageClass = 'stage-scanner';
    title = `Scanned ${ev.n} liquid markets`;
    pulseAgent('scanner', 400);
  }
  else if (t === 'plan' || t === 'bus_signal') {
    ftype = 'signal';
    if (ev.decision === 'ENTER') {
      cls = 'ev plan-enter';
      stage = 'SIGNAL'; stageClass = 'stage-signal';
      const dir = ev.direction || '';
      const dirCls = dir === 'UP' ? 'up' : 'down';
      title = `<span class="${dirCls}">▶ ENTER ${dir}</span> — ${ev.market || ev.raw || ''}`;
      const conv = ev.conviction != null ? `conv ${(ev.conviction*100).toFixed(0)}%` : '';
      const mid  = ev.mid != null ? `mid ${ev.mid}` : '';
      detail = [conv, mid, ev.rationale].filter(Boolean).join(' · ');
      pulseAgent('signal', 700);
      pulseAgent('orchestrator', 900);
      signalCount++;
    } else {
      cls = 'ev plan-skip';
      stage = 'SKIP'; stageClass = 'stage-skip';
      title = `Skip — ${ev.market || ev.raw || ''}`;
      detail = ev.reason || '';
      ftype = 'skip';
    }
  }
  else if (t === 'risk' || t === 'bus_risk_approved' || t === 'bus_risk_rejected') {
    const ok = t === 'bus_risk_approved' || ev.approved;
    cls = ok ? 'ev plan-enter' : 'ev plan-skip';
    stage = 'RISK'; stageClass = ok ? 'stage-signal' : 'stage-skip';
    ftype = ok ? 'signal' : 'skip';
    title = ok ? `✓ Risk approved — ${(ev.signal || {}).title || ''}` : `✗ Risk rejected — ${ev.reason || ''}`;
    detail = `equity $${(ev.equity||0).toFixed(0)} · exposure $${(ev.exposure||0).toFixed(0)} · open ${ev.n_open||0}`;
    pulseAgent('risk', 600);
    if (ok) pulseAgent('execution', 900);
  }
  else if (t === 'order' || t === 'bus_order_posted') {
    cls = 'ev order';
    stage = 'ORDER'; stageClass = 'stage-order';
    const dir = ev.direction || '';
    const dirCls = dir === 'UP' ? 'up' : 'down';
    title = `<span class="${dirCls}">◆ ORDER ${dir}</span> limit=${ev.limit} [${ev.strat || 'momentum'}]`;
    detail = `${ev.title || ev.market || ''} · conv ${ev.conviction != null ? (ev.conviction*100).toFixed(0)+'%' : '—'}`;
    pulseAgent('execution', 800);
    orderCount++;
  }
  else if (t === 'fill' || t === 'bus_filled') {
    cls = 'ev fill';
    stage = 'FILL'; stageClass = 'stage-fill';
    title = `✓ FILLED — ${ev.raw || ev.title || ''}`;
    pulseAgent('execution', 600);
  }
  else if (t === 'miss' || t === 'bus_missed') {
    cls = 'ev miss';
    stage = 'MISS'; stageClass = 'stage-miss';
    const dir = ev.direction || '';
    title = `✗ MISS ${dir} — limit ${ev.limit} never filled (${ev.held_s}s)`;
    detail = ev.market || '';
    pulseAgent('position', 400);
  }
  else if (t === 'exit' || t === 'bus_exit') {
    const win = (ev.pnl || 0) > 0;
    cls = 'ev ' + (win ? 'exit-win' : 'exit-loss');
    stage = 'EXIT'; stageClass = 'stage-exit';
    const pnlCls = win ? 'pnl-pos' : 'pnl-neg';
    const pnlStr = (ev.pnl >= 0 ? '+' : '') + (ev.pnl || 0).toFixed(4);
    title = `${win ? '✅' : '❌'} EXIT — <span class="${pnlCls}">$${pnlStr}</span> (${ev.reason || ''})`;
    detail = `${ev.market || ''} · exit @ ${ev.exit_px || ''}`;
    pulseAgent('execution', 800);
    pulseAgent('orchestrator', 600);
    ftype = 'exit';
    exitCount++;
  }
  else if (t === 'mirror' || t === 'bus_wallets_qualified' || t === 'bus_mirror_state') {
    cls = 'ev mirror';
    stage = 'MIRROR'; stageClass = 'stage-mirror';
    if (ev.subtype === 'exit') {
      const win = (ev.pnl || 0) > 0;
      const pnlStr = (ev.pnl >= 0 ? '+' : '') + (ev.pnl || 0).toFixed(4);
      title = `🪞 Mirror Exit — ${win ? '+' : ''}$${pnlStr} (${ev.reason || ''})`;
      detail = `wallet: ${ev.wallet || ''}`;
    } else if (ev.subtype === 'qualified') {
      title = `🪞 Wallets Qualified — ${ev.n || 0} wallets, ${ev.flow_tokens || 0} tokens`;
      detail = '';
    } else {
      title = `🪞 Mirror — ${ev.wallet || ev.raw || ''}`;
      detail = '';
    }
    pulseAgent('copytrader', 700);
    ftype = 'mirror';
  }
  else if (t === 'strategy' || t === 'bus_strategy_review') {
    cls = 'ev plan-enter';
    stage = 'STRATEGY'; stageClass = 'stage-signal';
    title = `🧠 Strategy Review — ${ev.status || ''} (${ev.n_trades || 0} trades)`;
    detail = ev.diagnosis || '';
    pulseAgent('strategy', 1000);
    ftype = 'signal';
  }
  else if (t === 'error') {
    cls = 'ev error';
    stage = 'ERROR'; stageClass = 'stage-error';
    title = ev.msg || ev.raw || 'Error';
    ftype = 'error';
  }
  else if (t === 'heartbeat') {
    return null;
  }
  else {
    return null;
  }

  if (!filters.has(ftype)) return null;
  const agentName = fromAgent || (t === 'tick' ? 'marketdata' : t === 'scan' ? 'scanner' : t === 'plan' ? 'signal' :
                    t === 'order' ? 'execution' : t === 'exit' ? 'position' : t === 'mirror' ? 'copytrader' : '');
  if (agentFilter && agentName && agentName !== agentFilter) return null;

  const agTag = agentName ? `<div class="ev-agent ag-${agentName}">${agentName}</div>` : '';

  const el = document.createElement('div');
  el.className = cls;
  el.dataset.ftype = ftype;
  el.dataset.agent = agentName;
  el.innerHTML = `
    <div class="ev-time">${fmtTime(ev.ts)}</div>
    ${agTag}
    <div class="ev-stage ${stageClass}">${stage}</div>
    <div class="ev-body">
      <div class="ev-title">${title}</div>
      ${detail ? `<div class="ev-detail">${detail}</div>` : ''}
    </div>`;
  return el;
}

function appendEv(ev) {
  const el = makeEv(ev);
  if (!el) return;
  const feed = document.getElementById('feed');
  feed.appendChild(el);
  totalEvents++;
  // trim to last 300
  while (feed.children.length > 300) feed.removeChild(feed.firstChild);
  if (autoScroll) feed.scrollTop = feed.scrollHeight;
  // update header stats
  document.getElementById('h-total').textContent = totalEvents;
  document.getElementById('h-signals').textContent = signalCount;
  document.getElementById('h-orders').textContent = orderCount;
  document.getElementById('h-exits').textContent = exitCount;
}

function connect() {
  const dot = document.getElementById('conn-dot');
  dot.className = '';
  es = new EventSource('/events');
  es.onopen = () => { dot.className = 'ok'; };
  es.onerror = () => {
    dot.className = '';
    setTimeout(connect, 3000);
  };
  es.onmessage = (e) => {
    try {
      const ev = JSON.parse(e.data);
      appendEv(ev);
    } catch(err) {}
  };
}

connect();
</script>
</body>
</html>"""


# ── live agent communication graph ────────────────────────────────────────────

def render_graph() -> str:
    """Live SVG graph: agent nodes + animated message packets traveling the edges,
    driven by the same /events SSE agentmsg stream."""
    return r"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>Agent Comms</title>
<style>
  :root{--bg:#0a0e14;--bg2:#0f1620;--bg3:#161d2a;--border:#1e2733;--dim:#5a6b82;
        --green:#3ddc84;--red:#ff5d5d;--yellow:#f0a500;--blue:#4d9fff;
        --teal:#2fd4c8;--purple:#9d78ff;--orange:#ff8c42;}
  *{box-sizing:border-box;margin:0;padding:0}
  body{background:var(--bg);color:#cfd8e3;font:13px/1.5 ui-monospace,Menlo,monospace;
       height:100vh;overflow:hidden;display:flex;flex-direction:column}
  .top{padding:8px 14px;border-bottom:1px solid var(--border);background:var(--bg2);
       display:flex;align-items:center;gap:12px;flex-shrink:0}
  .top h1{font-size:13px;font-weight:700;color:#fff}
  #status{font-size:11px;color:var(--dim)}
  #rate{margin-left:auto;font-size:11px;color:var(--dim)}
  .wrap{flex:1;display:flex;min-height:0}
  #stage{flex:1;position:relative}
  svg{width:100%;height:100%;display:block}
  .feed{width:340px;border-left:1px solid var(--border);background:var(--bg2);
        overflow-y:auto;flex-shrink:0;padding:6px}
  .feed h2{font-size:10px;text-transform:uppercase;letter-spacing:.1em;color:var(--dim);
           padding:4px 6px;position:sticky;top:0;background:var(--bg2)}
  .m{display:flex;gap:6px;align-items:baseline;padding:3px 6px;border-radius:4px;
     border-left:2px solid var(--border);margin-bottom:2px;background:var(--bg3);
     font-size:11px;animation:fadein .3s}
  @keyframes fadein{from{opacity:0;transform:translateX(8px)}to{opacity:1}}
  .m .t{color:var(--dim);font-size:9px;flex-shrink:0}
  .m .r{font-weight:700;flex-shrink:0}
  .m .s{color:#9fb0c5;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .node-label{font:700 12px ui-monospace,monospace;fill:#fff;text-anchor:middle;pointer-events:none}
  .node-sub{font:9px ui-monospace,monospace;fill:var(--dim);text-anchor:middle;pointer-events:none}
  .edge{stroke:var(--border);stroke-width:1.5;fill:none;opacity:.45}
  .legend{position:absolute;bottom:8px;left:10px;font-size:10px;color:var(--dim)}
  .legend b{color:#9fb0c5}
</style></head>
<body>
<div class="top">
  <h1>🕸 Agent Communication — live</h1>
  <span id="status">connecting…</span>
  <span id="rate">0 msg/s</span>
</div>
<div class="wrap">
  <div id="stage">
    <svg id="svg" viewBox="0 0 700 560" preserveAspectRatio="xMidYMid meet">
      <g id="edges"></g>
      <g id="packets"></g>
      <g id="nodes"></g>
    </svg>
    <div class="legend">packet color = sender · ring pulse = node active · <b>click node</b> filter feed</div>
  </div>
  <div class="feed"><h2>message log</h2><div id="log"></div></div>
</div>
<script>
const COLOR={orchestrator:'#f0a500',data:'#2fd4c8',signal:'#3ddc84',risk:'#ff8c42',
             scalp:'#4d9fff',copy:'#9d78ff',perp:'#2fd4c8',strategy:'#ffd700',broadcast:'#5a6b82'};
const ICON={orchestrator:'🎯',data:'📡',signal:'⚡',risk:'🛡',scalp:'📈',copy:'🪞',perp:'⚡',strategy:'🧠'};
// layout: orchestrator center, others ring around
const CX=350, CY=270;
const POS={
  orchestrator:[CX,CY],
  data:[CX,90], signal:[600,170], risk:[610,370],
  scalp:[CX,460], copy:[110,400], perp:[90,180], strategy:[200,90],
};
const R=38;
const AGENTS=Object.keys(POS);

const svgNS='http://www.w3.org/2000/svg';
const gEdges=document.getElementById('edges');
const gNodes=document.getElementById('nodes');
const gPackets=document.getElementById('packets');

// draw edges (everyone ↔ orchestrator; copy/perp/strategy broadcast too)
const EDGES=[['data','orchestrator'],['signal','orchestrator'],['risk','orchestrator'],
             ['scalp','orchestrator'],['copy','orchestrator'],['perp','orchestrator'],
             ['strategy','orchestrator']];
const edgeEl={};
EDGES.forEach(([a,b])=>{
  const [x1,y1]=POS[a],[x2,y2]=POS[b];
  const l=document.createElementNS(svgNS,'line');
  l.setAttribute('x1',x1);l.setAttribute('y1',y1);
  l.setAttribute('x2',x2);l.setAttribute('y2',y2);
  l.setAttribute('class','edge');
  gEdges.appendChild(l);
  edgeEl[a+'>'+b]=l; edgeEl[b+'>'+a]=l;
});

// draw nodes
const nodeEl={};
let filterAgent=null;
AGENTS.forEach(name=>{
  const [x,y]=POS[name];
  const g=document.createElementNS(svgNS,'g');
  g.style.cursor='pointer';
  const ring=document.createElementNS(svgNS,'circle');
  ring.setAttribute('cx',x);ring.setAttribute('cy',y);ring.setAttribute('r',R+5);
  ring.setAttribute('fill','none');ring.setAttribute('stroke',COLOR[name]);
  ring.setAttribute('stroke-width','2');ring.setAttribute('opacity','0');
  const c=document.createElementNS(svgNS,'circle');
  c.setAttribute('cx',x);c.setAttribute('cy',y);c.setAttribute('r',R);
  c.setAttribute('fill','#161d2a');c.setAttribute('stroke','#2a3646');
  c.setAttribute('stroke-width','2');
  const t1=document.createElementNS(svgNS,'text');
  t1.setAttribute('x',x);t1.setAttribute('y',y-2);t1.setAttribute('class','node-label');
  t1.textContent=ICON[name]+' '+name;
  const t2=document.createElementNS(svgNS,'text');
  t2.setAttribute('x',x);t2.setAttribute('y',y+13);t2.setAttribute('class','node-sub');
  t2.setAttribute('id','sub-'+name);t2.textContent='—';
  g.appendChild(ring);g.appendChild(c);g.appendChild(t1);g.appendChild(t2);
  g.onclick=()=>{filterAgent=filterAgent===name?null:name;
    AGENTS.forEach(n=>nodeEl[n].core.setAttribute('stroke',
      (!filterAgent||n===filterAgent)?'#2a3646':'#1a2230'));
    document.querySelectorAll('.m').forEach(m=>{
      m.style.display=(!filterAgent||m.dataset.f===filterAgent||m.dataset.tt===filterAgent)?'':'none';});
  };
  gNodes.appendChild(g);
  nodeEl[name]={ring,core:c,sub:t2};
});

function pulseNode(name){
  const n=nodeEl[name]; if(!n)return;
  n.ring.setAttribute('opacity','0.9');
  n.ring.animate([{opacity:.9,transform:'scale(1)'},{opacity:0,transform:'scale(1.25)'}],
    {duration:600,transformOrigin:`${POS[name][0]}px ${POS[name][1]}px`}).onfinish=()=>n.ring.setAttribute('opacity','0');
}

// animated packet from→to
function sendPacket(from,to,color){
  let [x1,y1]=POS[from]||POS.orchestrator;
  let dests = (to==='broadcast') ? AGENTS.filter(a=>a!==from) : [to];
  dests.forEach(d=>{
    const p2=POS[d]; if(!p2)return;
    const dot=document.createElementNS(svgNS,'circle');
    dot.setAttribute('r','5');dot.setAttribute('fill',color);
    dot.setAttribute('cx',x1);dot.setAttribute('cy',y1);
    dot.setAttribute('filter','');dot.style.filter='drop-shadow(0 0 4px '+color+')';
    gPackets.appendChild(dot);
    const anim=dot.animate(
      [{transform:`translate(0,0)`},{transform:`translate(${p2[0]-x1}px,${p2[1]-y1}px)`}],
      {duration:to==='broadcast'?900:650,easing:'cubic-bezier(.4,0,.5,1)'});
    anim.onfinish=()=>{dot.remove();pulseNode(d);};
    // flash edge
    const e=edgeEl[from+'>'+d];
    if(e){e.setAttribute('stroke',color);e.setAttribute('opacity','0.9');
      setTimeout(()=>{e.setAttribute('stroke','var(--border)');e.setAttribute('opacity','.45');},500);}
  });
  pulseNode(from);
}

// message feed
const logEl=document.getElementById('log');
let msgCount=0, lastRateT=Date.now(), rateCount=0;
function addLog(d){
  const m=document.createElement('div');
  m.className='m';m.dataset.f=d.from_agent;m.dataset.tt=d.to_agent;
  m.style.borderLeftColor=COLOR[d.from_agent]||'#1e2733';
  const tm=new Date((d.ts||0)*1000).toLocaleTimeString('en-US',{hour12:false});
  m.innerHTML=`<span class="t">${tm}</span>
    <span class="r" style="color:${COLOR[d.from_agent]}">${ICON[d.from_agent]||''}${d.from_agent}</span>
    <span style="color:var(--dim)">→</span>
    <span class="r" style="color:${COLOR[d.to_agent]||'#5a6b82'}">${d.to_agent}</span>
    <span class="s">${d.msg_type}${d.summary?' · '+d.summary:''}</span>`;
  if(filterAgent && d.from_agent!==filterAgent && d.to_agent!==filterAgent) m.style.display='none';
  logEl.insertBefore(m,logEl.firstChild);
  while(logEl.children.length>120) logEl.removeChild(logEl.lastChild);
}

function addActionLog(d){
  const m=document.createElement('div');
  m.className='m';m.dataset.f=d.agent;m.dataset.tt=d.agent;
  m.style.borderLeftColor=(d.level==='error'?'#ff5d5d':'#2a3646');
  m.style.opacity='.85';
  const tm=new Date((d.ts||0)*1000).toLocaleTimeString('en-US',{hour12:false});
  m.innerHTML=`<span class="t">${tm}</span>
    <span class="r" style="color:${COLOR[d.agent]}">${ICON[d.agent]||''}${d.agent}</span>
    <span class="s" style="color:#8595a8">${d.action||''} ${d.detail||''}</span>`;
  if(filterAgent && d.agent!==filterAgent) m.style.display='none';
  logEl.insertBefore(m,logEl.firstChild);
  while(logEl.children.length>140) logEl.removeChild(logEl.lastChild);
}

function handle(d){
  if(d.type==='action'){
    // internal self-action: pulse node only (no inter-agent packet), log it
    pulseNode(d.agent);
    addActionLog(d);
    msgCount++; rateCount++;
    return;
  }
  if(d.type!=='agentmsg') return;
  sendPacket(d.from_agent,d.to_agent,COLOR[d.from_agent]||'#888');
  addLog(d);
  msgCount++; rateCount++;
}

// registry poll for node liveness
async function pollReg(){
  try{
    const r=await fetch('/api/live'); if(!r.ok)return;
    const d=await r.json(); const reg=d.agent_registry||{}; const now=Date.now()/1000;
    AGENTS.forEach(n=>{
      const s=reg[n]; const sub=nodeEl[n].sub;
      if(s){const age=now-(s.ts||0); const max=n==='strategy'?7200:120; const alive=age<max;
        nodeEl[n].core.setAttribute('fill',alive?(s.status==='error'?'#2a0d0d':'#0d2418'):'#161d2a');
        sub.textContent=(alive?'●':'○')+' c'+(s.cycle||0);
      } else {sub.textContent='off';}
    });
  }catch(e){}
}
setInterval(pollReg,5000); pollReg();

// rate display
setInterval(()=>{
  const dt=(Date.now()-lastRateT)/1000;
  document.getElementById('rate').textContent=(rateCount/dt).toFixed(1)+' msg/s · '+msgCount+' total';
  rateCount=0; lastRateT=Date.now();
},2000);

// SSE
let es;
function connect(){
  es=new EventSource('/events');
  es.onopen=()=>document.getElementById('status').textContent='● live';
  es.onmessage=e=>{try{handle(JSON.parse(e.data));}catch(x){}};
  es.onerror=()=>{document.getElementById('status').textContent='○ reconnecting…';
    es.close();setTimeout(connect,2000);};
}
connect();
</script>
</body></html>"""
