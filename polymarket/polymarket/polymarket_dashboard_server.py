#!/usr/bin/env python3
"""
polymarket_dashboard_server.py — DEDICATED standalone dashboard for the
Polymarket trading system. Polymarket-only: MAS terminal, scalp, copy-mirror,
agent comms. NO robinhood, NO perp (those run their own servers).

Landing (/) = a thin Polymarket nav SPA whose tabs iframe the existing views:
  ◢ MAS Terminal · ⚡ Scalp · 🪞 Copy · ⏱ Timeline · 🔗 Graph

Routes (all served here, reusing existing render/data modules):
  /                     nav SPA (lands on MAS terminal)
  /terminal  /mas       live MAS terminal           (polymarket_terminal)
  /scalp     /api/scalp scalp live chart            (polymarket_scalp_live)
  /agent-live /api/live agent pipeline + snapshot    (polymarket_live_dashboard)
  /agent-timeline       SSE event timeline           (polymarket_event_stream)
  /agent-graph          live comms graph             (polymarket_event_stream)
  /events               SSE stream (terminal feed)   (polymarket_event_stream)
  /binary-live          binary system-flow           (polymarket_dashboard)
  /copytrade-live       copy pipeline                (polymarket_copytrade_dashboard.py)

Run:   POLY_DASH_PORT=7771 python3 -m agents.polymarket.polymarket_dashboard_server
"""
from __future__ import annotations

import json
import os
import sys
import time
from html import escape as esc
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.getenv("POLY_DASH_PORT", "7771"))
_HERE = Path(__file__).resolve().parent

# project root on path for agents.* imports when run as a file
_PROJ = Path(__file__).resolve().parent.parent.parent
if str(_PROJ) not in sys.path:
    sys.path.insert(0, str(_PROJ))


# ── Polymarket-only nav SPA ─────────────────────────────────────────────────
_SPA = r"""<!DOCTYPE html>
<html lang="en"><head>
<meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>◢ POLYMARKET · Trading System</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{--bg:#05080d;--line:#16202e;--txt:#c8e6d4;--dim:#5b7185;--accent:#39d98a;--violet:#a371f7}
html,body{height:100%;background:var(--bg);color:var(--txt);
  font-family:'SF Mono','JetBrains Mono','Fira Code',ui-monospace,monospace;font-size:12px;overflow:hidden}
body{display:flex;flex-direction:column;height:100vh}
#bar{display:flex;align-items:center;gap:16px;padding:6px 14px;
  background:linear-gradient(180deg,#0a1018,#070b11);border-bottom:1px solid var(--line);flex-shrink:0}
.logo{font-weight:700;font-size:14px;color:var(--accent);letter-spacing:.12em;
  text-shadow:0 0 10px rgba(57,217,138,.5)}
#nav{display:flex;gap:4px;flex:1}
.nv{padding:5px 16px;font-size:11px;font-weight:700;cursor:pointer;color:var(--dim);
  border:1px solid var(--line);border-radius:4px;white-space:nowrap;text-transform:uppercase;
  letter-spacing:.5px;transition:.12s;background:#0a0e14}
.nv:hover{color:var(--txt);background:#0c121a}
.nv.active{color:var(--bg);background:var(--accent);border-color:var(--accent)}
#clk{font-size:11px;color:var(--dim);white-space:nowrap;font-variant-numeric:tabular-nums}
#wrap{flex:1;min-height:0;display:flex}
#dframe{flex:1;width:100%;border:none;background:var(--bg)}
</style></head><body>
<div id="bar">
  <span class="logo">◢ POLYMARKET</span>
  <div id="nav">
    <span class="nv active" data-src="/terminal"       onclick="view(this)">◢ MAS Terminal</span>
    <span class="nv"        data-src="/scalp"          onclick="view(this)">⚡ Scalp</span>
    <span class="nv"        data-src="/copytrade-live" onclick="view(this)">🪞 Copy</span>
    <span class="nv"        data-src="/binary-live"    onclick="view(this)">🎯 Binary Flow</span>
    <span class="nv"        data-src="/agent-timeline" onclick="view(this)">⏱ Timeline</span>
    <span class="nv"        data-src="/agent-graph"    onclick="view(this)">🔗 Graph</span>
  </div>
  <span id="clk">—</span>
</div>
<div id="wrap"><iframe id="dframe" src="/terminal"></iframe></div>
<script>
let curSrc='/terminal';
function view(el){
  document.querySelectorAll('.nv').forEach(n=>n.classList.remove('active'));
  el.classList.add('active');
  const s=el.dataset.src;
  if(s!==curSrc){document.getElementById('dframe').src=s;curSrc=s;}
}
function clock(){const n=new Date();document.getElementById('clk').textContent=
  n.toUTCString().slice(17,25)+' UTC';}
setInterval(clock,1000);clock();
</script></body></html>"""


# ── embedded legacy pipeline views (iframed by the Copy / Binary-Flow tabs) ──
_CT_MOD = None

def _copy_pipeline_html() -> str:
    """CopyTrade pipeline view (polymarket_copytrade_dashboard.py render_html), Pipeline tab only."""
    global _CT_MOD
    try:
        if _CT_MOD is None:
            import importlib.util
            spec = importlib.util.spec_from_file_location(
                "ct_dash", _HERE / "polymarket_copytrade_dashboard.py")
            _CT_MOD = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(_CT_MOD)
        html = _CT_MOD.render_html()
        inject = ("<style>#btn-overview{display:none!important}</style>"
                  "<script>document.addEventListener('DOMContentLoaded',"
                  "()=>{try{showTab('pipeline')}catch(e){}});</script></body>")
        return html.replace("</body>", inject, 1)
    except Exception as e:  # noqa: BLE001
        return f"<h2>Error loading copy pipeline: {esc(str(e))}</h2>"


def _binary_flow_html() -> str:
    """Binary system-flow view (polymarket_dashboard render_html), Flow tab only."""
    try:
        from agents.polymarket import polymarket_dashboard as btd
        html = btd.render_html(include_whale=False)
        inject = ("<style>button[onclick*=\"'audit'\"]{display:none!important}</style>"
                  "<script>document.addEventListener('DOMContentLoaded',"
                  "()=>{try{showTab('flow')}catch(e){}});</script></body>")
        return html.replace("</body>", inject, 1)
    except Exception as e:  # noqa: BLE001
        return f"<h2>Error loading binary pipeline: {esc(str(e))}</h2>"


# ── HTTP handler ────────────────────────────────────────────────────────────
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):  # quiet
        pass

    def _send(self, body, ctype="text/html; charset=utf-8", code=200):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, data):
        self._send(json.dumps(data), "application/json")

    def _html(self, html):
        self._send(html)

    def do_GET(self):
        p = self.path.split("?")[0]
        try:
            if p in ("/", "/index.html", "/hub"):
                self._html(_SPA)
            elif p in ("/terminal", "/terminal/", "/mas"):
                from agents.polymarket import polymarket_terminal as term
                self._html(term.render_terminal())
            elif p in ("/scalp", "/scalp/", "/scalp-live"):
                from agents.polymarket import polymarket_scalp_live as sl
                self._html(sl.render_page())
            elif p == "/api/scalp":
                from agents.polymarket import polymarket_scalp_live as sl
                self._json(sl.live_data())
            elif p in ("/agent-live", "/agent-live/"):
                from agents.polymarket import polymarket_live_dashboard as ald
                self._html(ald._render_html())
            elif p == "/api/live":
                from agents.polymarket import polymarket_live_dashboard as ald
                self._json(ald._collect())
            elif p in ("/agent-timeline", "/agent-timeline/"):
                from agents.polymarket import polymarket_event_stream as es
                self._html(es.render_timeline())
            elif p in ("/agent-graph", "/agent-graph/"):
                from agents.polymarket import polymarket_event_stream as es
                self._html(es.render_graph())
            elif p == "/events":
                from agents.polymarket import polymarket_event_stream as es
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                es.sse_stream(self.wfile)
            elif p in ("/binary-live", "/binary-live/"):
                self._html(_binary_flow_html())
            elif p in ("/copytrade-live", "/copytrade-live/"):
                self._html(_copy_pipeline_html())
            elif p == "/health":
                self._json({"ok": True, "ts": time.time(), "service": "polymarket-dashboard"})
            else:
                self.send_error(404)
        except Exception as e:  # noqa: BLE001
            self._html(f"<h2>polymarket dashboard error on {p}: {e}</h2>")


def main():
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    print(f"◢ Polymarket dashboard → http://0.0.0.0:{PORT}/  (polymarket-only)", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
