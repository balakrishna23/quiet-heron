"""
perp_dashboard.py — Mobile-friendly remote control UI for the stock-perps agent.

Served by dashboard_v3 at /perp (and iframed into the Perp tab). Polls
/api/perp for status; uses POST /api/perp/<action> for control. The control
token is entered once and cached in localStorage; every mutating fetch sends
it as X-Auth-Token. Without a token, the server replies 401 — safe to expose
over the public cloudflare tunnel.

Pure HTML/CSS/JS, no build step. render_page() returns the full document.
"""

from __future__ import annotations


def render_page() -> str:
    return _PAGE


_PAGE = r"""<!doctype html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Perp Control</title>
<style>
:root{--bg:#0b0f17;--surf:#111827;--panel:#1f2937;--text:#e5e7eb;--dim:#9ca3af;
  --acc:#22d3ee;--ok:#10b981;--warn:#f59e0b;--err:#ef4444;--border:#374151;}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.4 -apple-system,BlinkMacSystemFont,system-ui,sans-serif;padding:12px}
h2{margin:0 0 8px;font-size:16px;color:var(--acc)}
.row{display:grid;gap:8px;margin-bottom:12px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:8px}
.tile{background:var(--surf);border:1px solid var(--border);border-radius:8px;padding:10px}
.tile .lbl{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.5px}
.tile .val{font-size:18px;font-weight:600;margin-top:4px}
.panel{background:var(--surf);border:1px solid var(--border);border-radius:8px;padding:12px;margin-bottom:12px}
button{background:var(--panel);color:var(--text);border:1px solid var(--border);
  border-radius:6px;padding:10px 12px;font-size:14px;cursor:pointer;min-height:40px}
button:hover{border-color:var(--acc)}
button.danger{background:#3b0a0a;border-color:var(--err);color:#fecaca}
button.go{background:#0a3b1d;border-color:var(--ok);color:#bbf7d0}
button.warn{background:#3b2a0a;border-color:var(--warn);color:#fde68a}
.btnrow{display:flex;gap:8px;flex-wrap:wrap}
input,select{background:var(--bg);color:var(--text);border:1px solid var(--border);
  border-radius:6px;padding:8px;font-size:14px;min-height:38px}
input{width:100%}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{padding:6px;border-bottom:1px solid var(--border);text-align:left}
th{color:var(--dim);font-weight:500;text-transform:uppercase;font-size:10px}
.pos{color:var(--ok)}.neg{color:var(--err)}.mut{color:var(--dim)}
.badge{display:inline-block;padding:2px 8px;border-radius:10px;font-size:11px;font-weight:600}
.b-live{background:#3b0a0a;color:#fecaca}.b-paper{background:#0a2540;color:#7dd3fc}
.b-on{background:#0a3b1d;color:#bbf7d0}.b-off{background:#1f2937;color:var(--dim)}
.b-rth{background:#0a3b1d;color:#bbf7d0}.b-closed{background:#3b2a0a;color:#fde68a}
#log{font-family:ui-monospace,monospace;font-size:11px;color:var(--dim);
  max-height:120px;overflow:auto;background:var(--bg);border:1px solid var(--border);
  border-radius:6px;padding:8px;white-space:pre-wrap}
.kv{display:grid;grid-template-columns:auto 1fr;gap:4px 12px;font-size:12px}
.kv b{color:var(--dim);font-weight:500}
</style>
</head><body>

<h2>📈 Perp Control · <span id="hdr-mode" class="badge b-paper">paper</span>
  <span id="hdr-rth" class="badge b-off">—</span>
  <span id="hdr-halt" class="badge b-off" style="display:none">HALTED</span>
</h2>

<div class="tiles row">
  <div class="tile"><div class="lbl">Equity</div><div class="val" id="t-eq">—</div></div>
  <div class="tile"><div class="lbl">Realized</div><div class="val" id="t-real">—</div></div>
  <div class="tile"><div class="lbl">Unrealized</div><div class="val" id="t-unr">—</div></div>
  <div class="tile"><div class="lbl">Open</div><div class="val" id="t-open">—</div></div>
  <div class="tile"><div class="lbl">WR</div><div class="val" id="t-wr">—</div></div>
  <div class="tile"><div class="lbl">Trades</div><div class="val" id="t-tr">—</div></div>
</div>

<div class="panel">
  <div class="kv" style="margin-bottom:8px">
    <b>Daemon</b><span id="k-dae">—</span>
    <b>Live key</b><span id="k-key">—</span>
    <b>Auth token</b><span id="k-tok">—</span>
  </div>
  <div class="btnrow">
    <button class="go"   onclick="post('start')">▶ Start</button>
    <button class="warn" onclick="post('stop')">⏸ Stop</button>
    <button class="danger" onclick="if(confirm('Close ALL open positions at market?')) post('flatten')">⛔ Flatten All</button>
  </div>
</div>

<div class="panel">
  <h3 style="margin:0 0 8px;font-size:14px;color:var(--dim)">Mode &amp; Kill-switch</h3>
  <div class="btnrow">
    <button onclick="post('mode',{mode:'paper'})">📝 Paper</button>
    <button class="danger" onclick="if(confirm('Switch to LIVE — real Hyperliquid orders. Continue?')) post('mode',{mode:'live'})">💸 Live</button>
    <button class="warn" onclick="post('halt',{on:true})">🛑 Halt new entries</button>
    <button onclick="post('halt',{on:false})">▶ Resume entries</button>
  </div>
</div>

<div class="panel">
  <h3 style="margin:0 0 8px;font-size:14px;color:var(--dim)">Tune Parameter</h3>
  <div class="row" style="grid-template-columns:1fr 1fr auto">
    <select id="pk">
      <option value="constants.RISK_PER_TRADE">RISK_PER_TRADE (frac)</option>
      <option value="constants.MAX_LEVERAGE">MAX_LEVERAGE</option>
      <option value="constants.MAX_OPEN">MAX_OPEN</option>
      <option value="constants.R_MULTIPLE">R_MULTIPLE</option>
      <option value="constants.MAX_HOLD_SEC">MAX_HOLD_SEC</option>
      <option value="constants.MAX_ENTRY_SPREAD_BPS">MAX_ENTRY_SPREAD_BPS</option>
      <option value="strategy.MOM_THRESH">MOM_THRESH</option>
      <option value="strategy.IMB_THRESH">IMB_THRESH</option>
      <option value="strategy.VOL_FLOOR_BPS">VOL_FLOOR_BPS</option>
      <option value="strategy.VOL_CEIL_BPS">VOL_CEIL_BPS</option>
      <option value="strategy.STOP_VOL_MULT">STOP_VOL_MULT</option>
      <option value="trader.MIN_CONF">MIN_CONF</option>
    </select>
    <input id="pv" placeholder="value">
    <button onclick="setParam()">Set</button>
  </div>
  <div class="mut" id="ovr-list" style="font-size:11px;margin-top:6px"></div>
</div>

<div class="panel">
  <h3 style="margin:0 0 8px;font-size:14px;color:var(--dim)">Open Positions</h3>
  <div id="pos-tbl">—</div>
</div>

<div class="panel">
  <h3 style="margin:0 0 8px;font-size:14px;color:var(--dim)">Auth Token</h3>
  <div class="row" style="grid-template-columns:1fr auto auto">
    <input id="tok" type="password" placeholder="X-Auth-Token (PERP_CONTROL_TOKEN)">
    <button onclick="saveTok()">Save</button>
    <button onclick="clearTok()">Clear</button>
  </div>
  <div class="mut" style="font-size:11px;margin-top:6px">Stored in localStorage on this device.</div>
</div>

<div class="panel">
  <h3 style="margin:0 0 8px;font-size:14px;color:var(--dim)">Log</h3>
  <div id="log"></div>
</div>

<script>
const $ = (id) => document.getElementById(id);
const TKEY = "perp_ctrl_token";
$("tok").value = localStorage.getItem(TKEY) || "";

function saveTok(){
  localStorage.setItem(TKEY, $("tok").value);
  log("token saved");
}
function clearTok(){
  localStorage.removeItem(TKEY);
  $("tok").value = "";
  log("token cleared");
}
function log(m){
  const t = new Date().toLocaleTimeString();
  $("log").textContent = `[${t}] ${m}\n` + $("log").textContent;
}
function fmt(n, d=2){
  if(n===null||n===undefined||isNaN(n)) return "—";
  return Number(n).toLocaleString(undefined,{minimumFractionDigits:d,maximumFractionDigits:d});
}
function cls(n){ return n>0?"pos":(n<0?"neg":""); }

async function post(action, payload={}){
  const tok = localStorage.getItem(TKEY) || "";
  if(!tok){ log("⚠ no auth token set"); return; }
  try{
    const r = await fetch("/api/perp/"+action, {
      method:"POST",
      headers:{"Content-Type":"application/json","X-Auth-Token":tok},
      body: JSON.stringify(payload),
    });
    const j = await r.json();
    log(action+" → "+(j.ok?"ok":"FAIL")+" "+(j.msg||JSON.stringify(j).slice(0,120)));
    refresh();
  }catch(e){ log("err "+action+": "+e); }
}

function setParam(){
  const k = $("pk").value, v = $("pv").value;
  if(!v){ log("value empty"); return; }
  post("param", {key:k, val:v});
}

async function refresh(){
  try{
    const r = await fetch("/api/perp");
    const s = await r.json();
    if(s.error){ log("status err: "+s.error); return; }
    $("hdr-mode").textContent = s.mode;
    $("hdr-mode").className = "badge " + (s.mode==="live"?"b-live":"b-paper");
    $("hdr-rth").textContent = s.rth?"RTH":"closed";
    $("hdr-rth").className = "badge " + (s.rth?"b-rth":"b-closed");
    $("hdr-halt").style.display = s.halt_entries?"inline-block":"none";
    $("hdr-halt").className = "badge b-live";

    $("t-eq").textContent   = "$"+fmt(s.equity);
    const real = $("t-real"); real.textContent = "$"+fmt(s.realized); real.className="val "+cls(s.realized);
    const unr  = $("t-unr");  unr.textContent  = "$"+fmt(s.unrealized,4); unr.className ="val "+cls(s.unrealized);
    $("t-open").textContent = s.open_count;
    $("t-wr").textContent   = (s.wr*100).toFixed(1)+"%";
    $("t-tr").textContent   = (s.wins||0)+"/"+(s.trades||0);

    $("k-dae").innerHTML = s.daemon?.running
      ? '<span class="badge b-on">running</span>'
      : (s.daemon?.loaded ? '<span class="badge b-off">loaded</span>' : '<span class="badge b-off">stopped</span>');
    $("k-key").innerHTML = s.live_key_present
      ? '<span class="badge b-on">present</span>' : '<span class="badge b-off">missing</span>';
    $("k-tok").innerHTML = s.control_token_set
      ? '<span class="badge b-on">set</span>' : '<span class="badge b-off">unset</span>';

    // positions
    const rows = s.open||[];
    if(!rows.length){
      $("pos-tbl").innerHTML = '<div class="mut">no open positions</div>';
    } else {
      let h = '<table><thead><tr><th>Ticker</th><th>Side</th><th>Entry</th><th>Mark</th>'
        +'<th>Stop</th><th>Tgt</th><th>Unreal</th><th>Hold</th></tr></thead><tbody>';
      for(const p of rows){
        h += `<tr><td><b>${p.ticker}</b></td>`
          +`<td>${p.side}</td><td>${fmt(p.entry,3)}</td><td>${fmt(p.mark,3)}</td>`
          +`<td>${fmt(p.stop,3)}</td><td>${fmt(p.target,3)}</td>`
          +`<td class="${cls(p.unreal)}">${fmt(p.unreal,4)}</td>`
          +`<td>${Math.floor(p.hold_sec/60)}m</td></tr>`;
      }
      $("pos-tbl").innerHTML = h+'</tbody></table>';
    }

    // overrides
    const ovr = s.overrides||{};
    const keys = Object.keys(ovr);
    if(keys.length){
      $("ovr-list").innerHTML = "active overrides: " + keys.map(k =>
        `<code style="color:var(--text)">${k}=${ovr[k]}</code>`).join(" · ");
    } else {
      $("ovr-list").textContent = "no overrides";
    }
  }catch(e){ log("refresh err: "+e); }
}

refresh();
setInterval(refresh, 4000);
</script>
</body></html>
"""
