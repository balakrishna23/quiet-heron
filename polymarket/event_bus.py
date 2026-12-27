"""
event_bus.py — the ONE normalized event contract the UI dashboard consumes.

The whole ecosystem speaks one event shape. Every live thing — a trade, an agent step, an
agent-to-agent message, a PnL tick, a news headline, a health change, an alert — is normalized to:

    {ts, type, agent, symbol, title, detail, level, data}

      ts      float epoch seconds
      type    'trade' | 'agent_step' | 'agent_comm' | 'pnl_tick' | 'news' | 'health' | 'alert' | <copytrade types>
      agent   who emitted it, e.g. 'robinhood:pead', 'copytrade', 'binary:scalp', 'perp'
      symbol  instrument/market if any (AAPL, BTC-UP, a condition_id…) else None
      title   one-line human summary (already truncated)
      detail  longer human detail (reason, pnl, message…)
      level   'info' | 'warn' | 'critical'
      data    the raw source dict (for drill-down)

PUBLISH side  → `publish(...)` appends to the canonical event log (agent_event_log.events).
READ side     → `recent(...)` UNIONS the canonical log with each agent's own store (RH trades/alerts,
                …) so the UI sees EVERYTHING from one call even before every agent publishes natively.

Read is FAIL-SOFT per source: a missing/broken store never breaks the feed (reliability first —
no silent blind, no hard dependency). This module is the seam between the agents server and the
separate UI dashboard; the UI imports nothing else from agent internals.
"""
from __future__ import annotations

import time
from typing import Any, Optional

CONTRACT = ("ts", "type", "agent", "symbol", "title", "detail", "level", "data")

_LOG = None


def _log():
    """Lazy singleton EventLog (the canonical append-only store). None if unavailable."""
    global _LOG
    if _LOG is None:
        try:
            from agents.agent_event_log import EventLog
            lg = EventLog()
            lg.start()          # start background writer thread; idempotent
            _LOG = lg
        except Exception:  # noqa: BLE001 — bus must never hard-fail on a missing backend
            _LOG = False
    return _LOG or None


def _ev(ts, type_, agent, symbol, title, detail, level, data) -> dict:
    """Build one normalized event (the contract shape)."""
    return {"ts": float(ts or 0.0), "type": type_, "agent": agent, "symbol": symbol,
            "title": (title or "")[:140], "detail": (detail or "")[:400], "level": level or "info",
            "data": data or {}}


# ── publish ────────────────────────────────────────────────────────────────────
def publish(type_: str, *, agent: str = "", symbol: Optional[str] = None, title: str = "",
            detail: str = "", level: str = "info", ts: Optional[float] = None, **data: Any) -> None:
    """Append a normalized event to the canonical log. Non-blocking, fail-soft."""
    lg = _log()
    if lg is None:
        return
    try:
        lg.emit(type_, condition_id=symbol, ts=ts,
                agent=agent, symbol=symbol, title=title, detail=detail, level=level, **data)
    except Exception:  # noqa: BLE001
        pass


# ── read-side normalizers (one per source; each fail-soft) ──────────────────────
def _from_canonical(since_ts: float, limit: int) -> list[dict]:
    lg = _log()
    if lg is None:
        return []
    try:
        rows = lg.query(since_ts=since_ts or None, limit=limit)
    except Exception:  # noqa: BLE001
        return []
    out = []
    for r in rows:
        p = getattr(r, "payload", {}) or {}
        out.append(_ev(getattr(r, "ts", 0), getattr(r, "type", "event"),
                       p.get("agent", "copytrade"), p.get("symbol") or getattr(r, "condition_id", None),
                       p.get("title") or _canon_title(getattr(r, "type", ""), p),
                       p.get("detail", ""), p.get("level", "info"), p))
    return out


def _canon_title(t: str, p: dict) -> str:
    sym = p.get("symbol") or p.get("question") or p.get("condition_id") or ""
    return f"{t.replace('_', ' ')} {str(sym)[:40]}".strip()


def _from_robinhood(since_ts: float, limit: int) -> list[dict]:
    out = []
    try:
        from agents.robinhood import robinhood_agent_store as S
        trades: list[dict] = []
        for strat in ("pead", "mr", "ma"):                 # recent_trades needs a strategy (None ≠ all)
            for mode in ("live", "paper"):
                try:
                    trades += S.recent_trades(strategy=strat, mode=mode, since_ts=since_ts) or []
                except Exception:  # noqa: BLE001
                    pass
        for t in trades[-limit:]:
            ev, sym, strat = t.get("event"), t.get("symbol"), t.get("strat", "")
            pnl = t.get("pnl")
            detail = (f"pnl {pnl:+.2f} {t.get('reason') or ''}".strip() if ev == "sell" and pnl is not None
                      else (t.get("reason") or t.get("kind") or ""))
            out.append(_ev(t.get("ts"), "trade", f"robinhood:{strat}", sym,
                           f"{(ev or '').upper()} {sym}", detail, "info", t))
    except Exception:  # noqa: BLE001
        pass
    try:
        from agents.robinhood import robinhood_agent_store as S
        for a in (S.recent_alerts(limit=limit, since_ts=since_ts) or []):
            lvl = a.get("level") or a.get("lvl") or "info"
            msg = a.get("msg") or a.get("message") or ""
            ats = a.get("ts") or (time.time() - float(a.get("age", 0) or 0))
            out.append(_ev(ats, "alert", f"robinhood:{a.get('src', '')}", None,
                           msg[:80], msg, "critical" if lvl in ("critical", "error") else lvl, a))
    except Exception:  # noqa: BLE001
        pass
    return out


_SOURCES = (_from_canonical, _from_robinhood)


def recent(since_ts: float = 0.0, limit: int = 200, types: Optional[list] = None) -> list[dict]:
    """Unified, normalized, newest-first event feed across all sources. Fail-soft per source."""
    # Fetch more than `limit` from each source so filtering/merging doesn't starve
    fetch = max(limit, 200)
    evs: list[dict] = []
    for src in _SOURCES:
        try:
            evs.extend(src(since_ts, fetch))
        except Exception:  # noqa: BLE001
            pass
    _TEST_SYMS = {"AAA", "BBB", "CCC", "ZZZ"}
    evs = [e for e in evs if e["ts"] > 1.0             # drop epoch-0 fixtures
           and e.get("symbol") not in _TEST_SYMS]       # drop test-run noise
    if types:
        tset = set(types)
        evs = [e for e in evs if e["type"] in tset]
    evs.sort(key=lambda e: e["ts"], reverse=True)
    return evs[:limit]
