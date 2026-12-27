"""
polymarket_mas.py — Multi-Agent System infrastructure for polymarket.

Architecture:
    Orchestrator
    ├── DataAgent    — market ticks, universe scan
    ├── SignalAgent  — momentum signal per market
    ├── RiskAgent    — exposure, daily loss, halt enforcement
    ├── ScalpAgent   — maker-order execution, position mgmt
    ├── CopyAgent    — wallet qualification + mirror execution
    ├── PerpAgent    — equity perp trades
    └── StrategyAgent — LLM strategic review (hourly, advisory)

Message bus: DB logs stream "agent_bus"
  {ts, id, from_agent, to_agent, msg_type, payload}

Agent registry: kv_set("agent_registry") → {name: {ts, status, cycle}}

Signal flow (happy path):
  DataAgent --[tick]--> Orchestrator
  Orchestrator --[eval_market]--> SignalAgent (per market)
  SignalAgent --[signal]--> Orchestrator
  Orchestrator --[risk_check]--> RiskAgent
  RiskAgent --[approved]--> Orchestrator
  Orchestrator --[enter]--> ScalpAgent
  ScalpAgent --[order_posted/filled/missed/exit]--> Orchestrator
  Orchestrator --[exposure_update]--> RiskAgent

CLI:
    python3 -m agents.polymarket.polymarket_mas           # run full MAS
    python3 -m agents.polymarket.polymarket_mas --status  # registry snapshot
    python3 -m agents.polymarket.polymarket_mas --bus 20  # tail bus messages
"""

from __future__ import annotations

import json
import logging
import time
import threading
import uuid
from pathlib import Path
from typing import Any

try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

log = logging.getLogger("mas")

BUS_STREAM = "agent_bus"
REGISTRY_KEY = "agent_registry"


def _fmt_summary(sm: dict) -> str:
    """Compact one-line summary of a run_cycle return dict for emit detail."""
    if not sm:
        return ""
    parts = [f"{k}={v}" for k, v in sm.items()
             if isinstance(v, (int, float, str, bool)) and v not in (None, "", 0)]
    return " ".join(parts[:6])


# ─────────────────────────────────────────────────────────────────────────────
# Message Bus
# ─────────────────────────────────────────────────────────────────────────────

_bus_count = 0


def bus_send(from_agent: str, to_agent: str, msg_type: str,
             payload: dict | None = None) -> str:
    """Post a message onto the agent bus. Returns message id."""
    global _bus_count
    mid = uuid.uuid4().hex[:10]
    db.log_add(BUS_STREAM, {
        "ts": time.time(),
        "id": mid,
        "from": from_agent,
        "to": to_agent,
        "type": msg_type,
        "payload": payload or {},
    })
    # bus grows ~10 msg/s with full action tracing — prune periodically so the
    # table (and the indexed tail scan) stays bounded. Keep newest 3000 (~5 min).
    _bus_count += 1
    if _bus_count % 500 == 0:
        try:
            db.log_prune(BUS_STREAM, keep=3000)
        except Exception:
            pass
    return mid


def bus_read(limit: int = 500) -> list[dict]:
    return db.log_read(BUS_STREAM, limit)


def bus_since(since_ts: float, to_agent: str | None = None) -> list[dict]:
    # ts-indexed query — no oldest-N blind spot as the bus grows.
    msgs = db.log_since(BUS_STREAM, since_ts)
    if to_agent:
        msgs = [m for m in msgs if m.get("to") in (to_agent, "broadcast")]
    return msgs


# ─────────────────────────────────────────────────────────────────────────────
# Agent Base
# ─────────────────────────────────────────────────────────────────────────────

# ── team org chart ────────────────────────────────────────────────────────────
# team → (lead, [members]). Lead aggregates/represents the team to orchestrator.
# Polymarket-only org. Two strategy teams (scalp + copy) both trade Polymarket;
# perp/Hyperliquid is NOT part of this MAS (runs as its own fleet if at all).
TEAMS = {
    "command":  ("orchestrator", ["orchestrator"]),
    "market":   ("scanner",      ["scanner", "marketdata"]),
    "scalp":    ("execution",    ["execution", "signal", "position"]),
    "copy":     ("copytrader",   ["copytrader", "copyscout"]),
    "ops":      ("risk",         ["risk", "health"]),
    "research": ("strategy",     ["strategy"]),
}
_AGENT_TEAM = {a: team for team, (_lead, members) in TEAMS.items() for a in members}
_TEAM_LEAD  = {team: lead for team, (lead, _m) in TEAMS.items()}


def team_of(agent_name: str) -> str:
    return _AGENT_TEAM.get(agent_name, "command")


def is_lead(agent_name: str) -> bool:
    return _TEAM_LEAD.get(team_of(agent_name)) == agent_name


class Agent:
    name: str = "base"
    interval: float = 20.0   # run_cycle cadence (seconds)

    def __init__(self):
        self._last_msg_ts = time.time()
        self._running = False
        self._thread: threading.Thread | None = None
        self._cycle = 0
        self.log = logging.getLogger(f"mas.{self.name}")

    # ── messaging helpers ────────────────────────────────────────────────────

    def send(self, to: str, msg_type: str, payload: dict | None = None) -> str:
        return bus_send(self.name, to, msg_type, payload)

    def broadcast(self, msg_type: str, payload: dict | None = None) -> str:
        return bus_send(self.name, "broadcast", msg_type, payload)

    def inbox(self) -> list[dict]:
        msgs = bus_since(self._last_msg_ts, self.name)
        if msgs:
            self._last_msg_ts = max(m.get("ts", 0) for m in msgs)
        return msgs

    def emit(self, action: str, detail: str = "", **fields) -> None:
        """Publish an internal execution event to the bus IMMEDIATELY.
        Every meaningful action goes here — nothing hidden. to='log' marks it a
        self-action (not inter-agent routing) so the UI renders it as the agent
        narrating itself rather than an A→B message."""
        bus_send(self.name, "log", "action",
                 {"action": action, "detail": detail, **fields})

    # ── registry ─────────────────────────────────────────────────────────────

    def _heartbeat(self, status: str = "ok", extra: dict | None = None):
        reg = db.kv_get(REGISTRY_KEY) or {}
        reg[self.name] = {
            "ts": int(time.time()),
            "status": status,
            "cycle": self._cycle,
            "team": team_of(self.name),
            "lead": is_lead(self.name),
            **(extra or {}),
        }
        db.kv_set(REGISTRY_KEY, reg)

    def report_to_lead(self, msg_type: str, payload: dict | None = None) -> str:
        """Send up the chain: member → its team lead (lead → orchestrator)."""
        lead = _TEAM_LEAD.get(team_of(self.name), "orchestrator")
        target = "orchestrator" if (lead == self.name) else lead
        return bus_send(self.name, target, msg_type, payload)

    # ── lifecycle ─────────────────────────────────────────────────────────────

    def run_cycle(self) -> dict:
        """Override: one work unit. Return summary dict."""
        return {}

    def on_message(self, msg: dict) -> dict | None:
        """Override: handle an inbound bus message. Return reply payload or None."""
        return None

    def _loop(self):
        self.log.info("%s starting (interval %.0fs)", self.name, self.interval)
        self._heartbeat("starting")
        while self._running:
            t0 = time.time()
            try:
                # process inbox — emit every handled message
                msgs = self.inbox()
                for msg in msgs:
                    try:
                        self.emit("handle", f"{msg.get('type','')} from {msg.get('from','')}",
                                  msg_type=msg.get("type"), src=msg.get("from"))
                        reply = self.on_message(msg)
                        if reply and msg.get("from"):
                            self.send(msg["from"], f"{msg['type']}_reply", reply)
                    except Exception as e:
                        self.log.warning("msg handler error: %s", e)
                        self.emit("error", f"msg handler: {e}", level="error")
                # run work cycle
                self.emit("cycle_start", f"cycle {self._cycle}")
                summary = self.run_cycle()
                ms = int((time.time() - t0) * 1000)
                self._cycle += 1
                sm = summary if isinstance(summary, dict) else {}
                self.emit("cycle_done", _fmt_summary(sm) or f"{ms}ms",
                          ms=ms, **{k: v for k, v in sm.items()
                                    if isinstance(v, (int, float, str, bool))})
                self._heartbeat("ok", sm)
            except Exception as e:
                self.log.warning("cycle error: %s", e)
                self.emit("error", f"cycle: {e}", level="error")
                self._heartbeat("error", {"error": str(e)})
            elapsed = time.time() - t0
            sleep = max(0, self.interval - elapsed)
            time.sleep(sleep)
        self._heartbeat("stopped")
        self.log.info("%s stopped", self.name)

    def start(self) -> "Agent":
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True, name=self.name)
        self._thread.start()
        return self

    def stop(self):
        self._running = False

    def join(self):
        if self._thread:
            self._thread.join()


# ─────────────────────────────────────────────────────────────────────────────
# DataAgent — market ticks + universe
# ─────────────────────────────────────────────────────────────────────────────

class MarketDataAgent(Agent):
    """ONE job: log live price ticks to the DB. Nothing else."""
    name = "marketdata"
    interval = 20.0

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_scalp_logger as logger
        except ImportError:
            from agents.polymarket import polymarket_scalp_logger as logger
        n = logger.log_once()
        self.broadcast("tick", {"n_logged": n})
        return {"n_logged": n}


class ScannerAgent(Agent):
    """ONE job: maintain the tradeable-market universe (gamma scan + cache)."""
    name = "scanner"
    interval = 60.0   # universe changes slowly; no need for 20s

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_market_scanner as scanner
        except ImportError:
            from agents.polymarket import polymarket_market_scanner as scanner
        markets = scanner.all_scalp_markets() or []
        self.broadcast("scan", {"n_markets": len(markets)})
        return {"n_markets": len(markets)}


# ─────────────────────────────────────────────────────────────────────────────
# SignalAgent — momentum signal per market
# ─────────────────────────────────────────────────────────────────────────────

class SignalAgent(Agent):
    name = "signal"
    interval = 20.0

    MOM_K = 2
    MOMENTUM_CATEGORIES = {"esports", "tweet"}

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_scalp as scalp
            from . import polymarket_market_scanner as scanner
            from . import polymarket_orderflow as orderflow
        except ImportError:
            from agents.polymarket import polymarket_scalp as scalp
            from agents.polymarket import polymarket_market_scanner as scanner
            from agents.polymarket import polymarket_orderflow as orderflow

        markets = scanner.all_scalp_markets() or []
        n_signals = 0
        n_skipped = 0

        for m in markets:
            cid = m.get("condition_id")
            if not cid:
                continue
            title = m.get("title") or m.get("asset") or ""
            category = m.get("category") or scanner.categorize(title)

            if category not in self.MOMENTUM_CATEGORIES:
                n_skipped += 1
                continue

            recent = scalp._recent_prices_for_cid(cid, max_n=20)
            if len(recent) < self.MOM_K + 1:
                n_skipped += 1
                continue

            up_mid = recent[-1]
            sig = scalp.momentum_signal(up_mid, recent, k=self.MOM_K,
                                        tp=0.05, sl=0.03)
            if sig.get("action") != "SCALP":
                n_skipped += 1
                continue

            direction = sig["direction"]
            up_tok = (m.get("tokens") or [None])[0]
            chain_flow = orderflow.net_flow(str(up_tok), window=90) if up_tok else None

            n_signals += 1
            self.send("orchestrator", "signal", {
                "cid": cid,
                "title": title[:50],
                "category": category,
                "direction": direction,
                "up_mid": up_mid,
                "tp": sig.get("tp"),
                "sl": sig.get("sl"),
                "chain_flow": chain_flow,
                "market": m,
            })

        return {"n_signals": n_signals, "n_skipped": n_skipped,
                "n_markets": len(markets)}


# ─────────────────────────────────────────────────────────────────────────────
# RiskAgent — exposure, daily loss, halt
# ─────────────────────────────────────────────────────────────────────────────

class RiskAgent(Agent):
    name = "risk"
    interval = 10.0

    START_BANKROLL = 500.0
    DAILY_LOSS_LIMIT = 25.0
    MAX_DRAWDOWN = 100.0
    MAX_EXPOSURE = 60.0
    MAX_OPEN = 6

    def _state(self) -> dict:
        # Single authority over BOTH books (scalp + copy). Same numbers the
        # executors gate on → no divergence between what risk says and what fires.
        try:
            from . import polymarket_unified_risk as urisk
        except ImportError:
            from agents.polymarket import polymarket_unified_risk as urisk
        u = urisk.state()
        return {"day_pnl": u["today_pnl"], "total_pnl": u["total_pnl"],
                "exposure": u["exposure"], "n_open": u["open"],
                "equity": u["equity"], "halted": u["halted"],
                "scalp": u["scalp"], "copy": u["copy"]}

    def run_cycle(self) -> dict:
        s = self._state()
        # publish unified snapshot — executors read this (fresh<30s) as the gate
        db.kv_set("mas_risk", {**s, "ts": int(time.time())})
        db.kv_set("risk_agent_state", s)
        if s["halted"]:
            self.broadcast("risk_halt", {"reason": s["halted"], **s})
        return {"day_pnl": s["day_pnl"], "total_pnl": s["total_pnl"],
                "exposure": s["exposure"], "n_open": s["n_open"],
                "halted": s["halted"]}

    def on_message(self, msg: dict) -> dict | None:
        if msg.get("type") == "risk_check":
            s = self._state()
            approved = s["halted"] is None
            reply_type = "risk_approved" if approved else "risk_rejected"
            self.send("orchestrator", reply_type, {**s,
                       "signal": msg["payload"].get("signal"),
                       "reason": s["halted"]})
            return None
        return None


# ─────────────────────────────────────────────────────────────────────────────
# ExecutionAgent — opens NEW scalp entries (risk-gated). PositionAgent owns exits.
# ─────────────────────────────────────────────────────────────────────────────

class ExecutionAgent(Agent):
    """ONE job: open new scalp entries, gated by the shared risk authority.
    Does NOT manage exits — that's PositionAgent. Enforces the SAME halt the
    RiskAgent publishes, so the risk gate is real, not cosmetic."""
    name = "execution"
    interval = 20.0

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_scalp_trader as trader
        except ImportError:
            from agents.polymarket import polymarket_scalp_trader as trader
        r = trader.scan_new_entries()
        if r.get("entered", 0) > 0:
            self.send("orchestrator", "order_posted",
                      {"entered": r["entered"], "open": r["open"],
                       "strat": "momentum"})
        elif r.get("halted"):
            self.emit("gated", f"halted: {r['halted']}", halted=r["halted"])
        return {"entered": r.get("entered", 0), "open": r.get("open"),
                "pending": r.get("pending"), "halted": r.get("halted")}


class PositionAgent(Agent):
    """ONE job: manage open scalp positions — exits (TP/SL/time) + pending-fill
    resolution. Runs every cycle even when halted (open risk must be managed)."""
    name = "position"
    interval = 20.0

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_scalp_trader as trader
        except ImportError:
            from agents.polymarket import polymarket_scalp_trader as trader
        before = len(db.get_state("open", []) or [])
        r = trader.manage_positions()
        closed = before - r.get("open", before)
        if closed > 0:
            self.send("orchestrator", "exit", {"closed": closed, "open": r["open"]})
        return r


# ─────────────────────────────────────────────────────────────────────────────
# CopyScoutAgent — ingest chain + qualify wallets. CopyTraderAgent — mirror them.
# ─────────────────────────────────────────────────────────────────────────────

class CopyScoutAgent(Agent):
    """ONE job: ingest on-chain flow + publish qualified wallets / recent flow
    into the DB (the bridge). Feeds both the copy trader AND the binary signal
    layer's conviction hint."""
    name = "copyscout"
    interval = 15.0

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_copy_bridge as bridge
        except ImportError:
            from agents.polymarket import polymarket_copy_bridge as bridge
        br = bridge.sync_once()
        if br.get("qualified_wallets", 0) > 0:
            self.broadcast("wallets_qualified",
                           {"n": br["qualified_wallets"],
                            "flow_tokens": br.get("tokens", 0)})
        return br


class CopyTraderAgent(Agent):
    """ONE job: mirror qualified wallets' fills (TAKER round-trip), gated by the
    shared risk authority. Reads what CopyScoutAgent published."""
    name = "copytrader"
    interval = 20.0

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_copymirror as mirror
        except ImportError:
            from agents.polymarket import polymarket_copymirror as mirror
        mr = mirror.run_once()
        if mr.get("open", 0) > 0 or mr.get("qualified", 0) > 0:
            self.broadcast("mirror_state", mr)
        return {"mirror_open": mr.get("open", 0),
                "mirror_qualified": mr.get("qualified", 0),
                "halted": mr.get("halted")}


# ─────────────────────────────────────────────────────────────────────────────
# PerpAgent — equity perp positions
# ─────────────────────────────────────────────────────────────────────────────

class PerpAgent(Agent):
    name = "perp"
    interval = 30.0

    def run_cycle(self) -> dict:
        try:
            from . import perp_trader as pt
        except ImportError:
            from agents.polymarket import perp_trader as pt

        try:
            result = pt.run_once() if hasattr(pt, "run_once") else {}
        except Exception as e:
            result = {"error": str(e)}

        hb = db.kv_get("perp_heartbeat") or {}
        return {"equity": hb.get("equity"), "open": hb.get("open", 0),
                "mode": hb.get("mode", "paper")}


# ─────────────────────────────────────────────────────────────────────────────
# StrategyAgent — LLM strategic review (slow, advisory)
# ─────────────────────────────────────────────────────────────────────────────

class StrategyAgent(Agent):
    name = "strategy"
    interval = 3600.0   # hourly

    def run_cycle(self) -> dict:
        try:
            from . import polymarket_scalp_strategist as strat
        except ImportError:
            from agents.polymarket import polymarket_scalp_strategist as strat

        try:
            review = strat.run_review()
            self.broadcast("strategy_review", {
                "status": review.get("status"),
                "n_trades": review.get("n_trades", 0),
                "diagnosis": (review.get("diagnosis") or "")[:200],
                "suggestions": review.get("param_suggestions", {}),
            })
            return {"status": review.get("status"),
                    "n_trades": review.get("n_trades", 0)}
        except Exception as e:
            return {"error": str(e)}


# ─────────────────────────────────────────────────────────────────────────────
# Orchestrator — routes messages between agents
# ─────────────────────────────────────────────────────────────────────────────

class Orchestrator(Agent):
    name = "orchestrator"
    interval = 5.0   # fast loop to route messages quickly

    # tracks pending risk checks: signal_id → signal payload
    _pending: dict[str, dict]

    def __init__(self):
        super().__init__()
        self._pending = {}
        self._n_routed = 0
        self._n_approved = 0
        self._n_rejected = 0

    def on_message(self, msg: dict) -> dict | None:
        t = msg.get("type")
        payload = msg.get("payload", {})
        frm = msg.get("from", "")

        # ignore own broadcasts — inbox includes to=broadcast, would re-broadcast forever
        if frm == self.name:
            return None

        # DataAgent tick → log it
        if t == "tick":
            self.log.info("tick: %d logged across %d markets",
                          payload.get("n_logged", 0), payload.get("n_markets", 0))

        # SignalAgent found a signal → request risk check
        elif t == "signal":
            sig_id = msg.get("id", uuid.uuid4().hex[:10])
            self._pending[sig_id] = payload
            self.send("risk", "risk_check", {"signal": payload, "sig_id": sig_id})
            self._n_routed += 1
            self.log.info("route: signal %s %s → risk_check",
                          payload.get("direction", ""), payload.get("title", ""))

        # RiskAgent approved. ExecutionAgent owns entries and enforces the SAME
        # halt RiskAgent publishes (kv mas_risk) — so this is the audit record of
        # the gate decision, not a separate dispatch. No cosmetic "enter" send.
        elif t == "risk_approved":
            sig = payload.get("signal", {})
            sig_id = next((k for k, v in self._pending.items()
                           if v.get("cid") == sig.get("cid")), None)
            self._n_approved += 1
            self.log.info("approve: %s %s (equity $%.0f, exposure $%.0f)",
                          sig.get("direction", ""), sig.get("title", "")[:30],
                          payload.get("equity", 0), payload.get("exposure", 0))
            if sig_id:
                self._pending.pop(sig_id, None)

        # RiskAgent rejected
        elif t == "risk_rejected":
            sig = payload.get("signal", {})
            self._n_rejected += 1
            self.log.info("reject: %s — %s", sig.get("title", "")[:30],
                          payload.get("reason", ""))

        # ScalpAgent/CopyAgent execution events → broadcast for timeline
        elif t in ("order_posted", "order_rejected", "filled", "missed", "exit"):
            self.broadcast(t, payload)

        # StrategyAgent advisory
        elif t == "strategy_review":
            self.log.info("strategy review: %s (%d trades)",
                          payload.get("status"), payload.get("n_trades", 0))

        elif t == "risk_halt":
            self.log.warning("risk halt: %s", payload.get("reason"))

        return None

    def run_cycle(self) -> dict:
        return {"n_routed": self._n_routed,
                "n_approved": self._n_approved,
                "n_rejected": self._n_rejected,
                "pending": len(self._pending)}


# ─────────────────────────────────────────────────────────────────────────────
# HealthAgent — in-process monitor: per-agent staleness + system health snapshot
# ─────────────────────────────────────────────────────────────────────────────

class HealthAgent(Agent):
    """ONE job: watch every other agent's heartbeat + data freshness, publish a
    single health snapshot, and raise alerts on stale/dead agents. Complements
    the external launchd watchdog (which can only see the whole MAS, not agents)."""
    name = "health"
    interval = 30.0

    # per-agent staleness budget = ~3× its interval (strategy is hourly)
    BUDGETS = {"marketdata": 70, "scanner": 200, "signal": 70, "risk": 40,
               "execution": 70, "position": 70, "copyscout": 60,
               "copytrader": 70, "strategy": 7800,
               "orchestrator": 20, "health": 120}

    def run_cycle(self) -> dict:
        reg = db.kv_get(REGISTRY_KEY) or {}
        now = time.time()
        stale, ok = [], []
        for name, budget in self.BUDGETS.items():
            if name == self.name:
                continue
            s = reg.get(name)
            age = now - (s.get("ts") or 0) if s else 1e9
            if s and s.get("status") == "ok" and age <= budget:
                ok.append(name)
            else:
                stale.append({"agent": name, "age": round(age),
                              "status": (s or {}).get("status", "missing")})
        tick_age = db.newest_price_age()
        healthy = (not stale) and (tick_age is not None and tick_age < 180)
        snap = {"ts": int(now), "healthy": healthy, "ok": ok,
                "stale": stale, "tick_age": round(tick_age) if tick_age else None,
                "n_ok": len(ok), "n_stale": len(stale)}
        db.kv_set("mas_health", snap)

        # ── per-team rollup ──────────────────────────────────────────────────
        ok = ok + [self.name]   # health is running iff this cycle executes
        stale_names = {s["agent"] for s in stale}
        mas_risk = db.kv_get("mas_risk") or {}
        teams = {}
        for team, (lead, members) in TEAMS.items():
            m_ok = [m for m in members if m in ok]
            m_down = [m for m in members if m in stale_names]
            t = {"lead": lead, "members": members,
                 "n_ok": len(m_ok), "n_down": len(m_down),
                 "healthy": not m_down,
                 "lead_alive": lead not in stale_names}
            if team in ("scalp", "copy"):
                book = mas_risk.get(team, {})
                t["pnl"] = book.get("total_pnl")
                t["exposure"] = book.get("exposure")
                t["risk_halted"] = book.get("halted")
            teams[team] = t
        db.kv_set("mas_teams", teams)

        if stale:
            self.broadcast("health_alert", {"stale": stale, "tick_age": snap["tick_age"]})
            self.emit("alert", f"{len(stale)} stale: "
                      + ", ".join(s["agent"] for s in stale))
        n_teams_ok = sum(1 for t in teams.values() if t["healthy"])
        return {"healthy": healthy, "n_ok": len(ok), "n_stale": len(stale),
                "teams_ok": f"{n_teams_ok}/{len(teams)}", "tick_age": snap["tick_age"]}


# ─────────────────────────────────────────────────────────────────────────────
# System launcher
# ─────────────────────────────────────────────────────────────────────────────

def build_system() -> list[Agent]:
    return [
        Orchestrator(),
        MarketDataAgent(),
        ScannerAgent(),
        SignalAgent(),
        RiskAgent(),
        ExecutionAgent(),
        PositionAgent(),
        CopyScoutAgent(),
        CopyTraderAgent(),
        StrategyAgent(),
        HealthAgent(),
    ]


def run_system():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    agents = build_system()
    # prune registry to the current roster — drops stale keys from prior rosters
    db.kv_set(REGISTRY_KEY, {a.name: {"ts": int(time.time()), "status": "starting",
                                       "cycle": 0} for a in agents})
    log.info("Starting BinaryTrade MAS — %d agents", len(agents))
    for a in agents:
        a.start()
    try:
        while True:
            time.sleep(5)
            # print registry summary
            reg = db.kv_get(REGISTRY_KEY) or {}
            alive = [n for n, s in reg.items() if s.get("status") == "ok"]
            log.info("alive: %s", alive)
    except KeyboardInterrupt:
        log.info("Shutting down...")
        for a in agents:
            a.stop()


def status() -> dict:
    reg = db.kv_get(REGISTRY_KEY) or {}
    now = time.time()
    budgets = HealthAgent.BUDGETS
    result = {}
    for name, s in reg.items():
        age = int(now - (s.get("ts") or 0))
        result[name] = {**s, "age_s": age,
                         "alive": age < budgets.get(name, 120)}
    return result


def tail_bus(n: int = 20) -> list[dict]:
    msgs = bus_read(n)
    return msgs[-n:]


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--teams", action="store_true", help="team org + rollup")
    ap.add_argument("--bus", type=int, default=0, help="tail last N bus messages")
    args = ap.parse_args()

    if args.teams:
        teams = db.kv_get("mas_teams") or {}
        reg = db.kv_get(REGISTRY_KEY) or {}
        now = time.time()
        for team, (lead, members) in TEAMS.items():
            t = teams.get(team, {})
            hp = "●" if t.get("healthy") else "○"
            extra = ""
            if team in ("scalp", "copy"):
                extra = f"  pnl=${t.get('pnl')} expo=${t.get('exposure')}"
                if t.get("risk_halted"):
                    extra += f"  HALT:{t['risk_halted']}"
            print(f"{hp} {team.upper():9s} lead={lead:11s} "
                  f"{t.get('n_ok',0)}/{len(members)} ok{extra}")
            for m in members:
                s = reg.get(m, {})
                age = int(now - (s.get('ts') or 0))
                star = "★" if m == lead else " "
                print(f"    {star} {m:12s} {s.get('status','?'):6s} "
                      f"c={s.get('cycle','?')} {age}s")
    elif args.status:
        print(json.dumps(status(), indent=2))
    elif args.bus:
        msgs = tail_bus(args.bus)
        for m in msgs:
            t = time.strftime("%H:%M:%S", time.localtime(m.get("ts", 0)))
            print(f"{t}  [{m.get('from','?'):12s}→{m.get('to','?'):12s}]  "
                  f"{m.get('type','?')}")
            if m.get("payload"):
                p = m["payload"]
                if "title" in p:
                    print(f"          {p['title'][:60]}")
                elif "reason" in p:
                    print(f"          reason: {p['reason']}")
    else:
        run_system()


if __name__ == "__main__":
    main()
