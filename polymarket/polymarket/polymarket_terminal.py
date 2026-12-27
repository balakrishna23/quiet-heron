"""
polymarket_terminal.py — Live trading terminal for the Polymarket MAS.

ONE page that shows the multi-agent system AS IT RUNS:
  • Live comms graph — 11 agents grouped by team; animated packets ride the
    edges whenever one agent messages another (signal→risk→execution→…).
  • Decision pipeline lane — lights up stage-by-stage as a candidate flows
    market-data → signal → risk → execution → position/exit.
  • Decision/comms tape — real-time feed of every inter-agent message + every
    internal action (to='log'), color-coded.
  • Trade tape + open book — scalp + copy-mirror entries, exits, PnL.

Data sources (both already served by dashboard_v3.py):
  • /events     SSE  — real-time push: agentmsg / action / plan / exit / mirror
  • /api/live   JSON — 3s snapshot: agent_registry, mas_teams, mas_health,
                       mas_risk, scalp, copymirror

Polymarket-only. No perp, no robinhood.

Route wired in dashboard_v3.py:  GET /terminal  →  render_terminal()
"""
from __future__ import annotations


def render_terminal() -> str:
    return _PAGE


# Fixed node layout (viewBox 0 0 1000 720). Grouped by team; lead flagged.
# x,y are SVG coords. team drives the cluster color.
_NODES = {
    "orchestrator": {"x": 500, "y": 90,  "team": "command",  "lead": True},
    "scanner":      {"x": 175, "y": 210, "team": "market",   "lead": True},
    "marketdata":   {"x": 130, "y": 330, "team": "market",   "lead": False},
    "signal":       {"x": 360, "y": 250, "team": "scalp",    "lead": False},
    "execution":    {"x": 330, "y": 470, "team": "scalp",    "lead": True},
    "position":     {"x": 470, "y": 560, "team": "scalp",    "lead": False},
    "risk":         {"x": 640, "y": 250, "team": "ops",      "lead": True},
    "health":       {"x": 720, "y": 150, "team": "ops",      "lead": False},
    "copytrader":   {"x": 830, "y": 360, "team": "copy",     "lead": True},
    "copyscout":    {"x": 880, "y": 500, "team": "copy",     "lead": False},
    "strategy":     {"x": 180, "y": 560, "team": "research", "lead": True},
}

import json as _json
_NODES_JSON = _json.dumps(_NODES)


_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>◢ POLYMARKET · LIVE MAS TERMINAL</title>
<style>
:root{
  --bg:#05080d; --panel:#0a0f17; --panel2:#0d1420; --border:#16202e;
  --grid:#0c141f; --text:#c8e6d4; --dim:#5b7185; --accent:#39d98a;
  --cyan:#3fd0e0; --amber:#e3b341; --red:#f85149; --violet:#a371f7;
  --blue:#58a6ff; --glow:#39d98a;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{height:100%}
body{background:var(--bg);color:var(--text);
  font-family:"SF Mono","JetBrains Mono","Fira Code",ui-monospace,monospace;
  font-size:12px;line-height:1.5;overflow:hidden}
body::before{content:"";position:fixed;inset:0;pointer-events:none;z-index:999;
  background:repeating-linear-gradient(0deg,transparent 0,transparent 2px,rgba(0,0,0,.18) 3px);
  opacity:.35;mix-blend-mode:multiply}

/* ── top status bar ── */
.bar{display:flex;align-items:center;gap:14px;padding:7px 14px;
  background:linear-gradient(90deg,#0a1018,#070b11);border-bottom:1px solid var(--border);
  height:42px;white-space:nowrap;overflow-x:auto}
.bar .brand{font-weight:700;letter-spacing:.12em;color:var(--accent);
  text-shadow:0 0 10px rgba(57,217,138,.5)}
.stat{display:flex;flex-direction:column;line-height:1.15}
.stat .k{font-size:8.5px;color:var(--dim);text-transform:uppercase;letter-spacing:.1em}
.stat .v{font-size:13px;font-weight:700}
.sep{width:1px;height:24px;background:var(--border)}
.live-dot{width:8px;height:8px;border-radius:50%;background:var(--accent);
  box-shadow:0 0 8px var(--accent);animation:blink 1.4s infinite}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.25}}
.pos{color:var(--accent)}.neg{color:var(--red)}.warn{color:var(--amber)}
.muted{color:var(--dim)}

/* ── layout ── */
.wrap{display:grid;grid-template-columns:1.55fr 1fr;
  grid-template-rows:1fr;height:calc(100vh - 42px);min-height:0}
.left{display:grid;grid-template-rows:1fr auto;border-right:1px solid var(--border);
  min-width:0;min-height:0;overflow:hidden}
.right{display:grid;grid-template-rows:1.5fr 1fr;min-width:0;min-height:0;overflow:hidden}

.pane{position:relative;overflow:hidden;display:flex;flex-direction:column;
  min-height:0;min-width:0}
.pane-hd{display:flex;align-items:center;justify-content:space-between;
  padding:5px 12px;background:var(--panel2);border-bottom:1px solid var(--border);
  font-size:9.5px;text-transform:uppercase;letter-spacing:.14em;color:var(--dim)}
.pane-hd b{color:var(--cyan);font-weight:700}
.right .pane{border-bottom:1px solid var(--border)}

/* ── graph ── */
#graph{flex:1;min-height:0;width:100%;background:
  radial-gradient(circle at 50% 35%,rgba(57,217,138,.05),transparent 60%),
  linear-gradient(var(--grid) 1px,transparent 1px) 0 0/100% 28px,
  linear-gradient(90deg,var(--grid) 1px,transparent 1px) 0 0/28px 100%,
  var(--bg)}
.edge{stroke:#13202e;stroke-width:1.2;fill:none}
.edge.hot{stroke:var(--accent);stroke-width:2;filter:drop-shadow(0 0 4px var(--accent))}
.node circle.body{fill:var(--panel2);stroke:#1d3043;stroke-width:1.5;
  transition:stroke .25s,filter .25s}
.node.lead circle.body{stroke:#27485f;stroke-width:2}
.node.t-command circle.body{stroke:var(--violet)}
.node.fire circle.body{stroke:var(--accent);filter:drop-shadow(0 0 10px var(--accent))}
.node.fire-risk circle.body{stroke:var(--amber);filter:drop-shadow(0 0 10px var(--amber))}
.node.fire-red circle.body{stroke:var(--red);filter:drop-shadow(0 0 10px var(--red))}
.node text.nm{fill:var(--text);font-size:10px;text-anchor:middle;font-weight:600}
.node text.tm{fill:var(--dim);font-size:7.5px;text-anchor:middle;text-transform:uppercase;letter-spacing:.08em}
.node .ring{fill:none;stroke:var(--accent);stroke-width:2;opacity:0}
.node.stale circle.body{opacity:.35}
.node .lead-pip{fill:var(--amber)}
.pkt{fill:var(--accent);filter:drop-shadow(0 0 6px var(--accent))}
.glabel{fill:var(--dim);font-size:8px;text-transform:uppercase;letter-spacing:.14em}

/* ── pipeline lane ── */
.pipe{display:flex;align-items:stretch;gap:0;padding:8px 10px;background:var(--panel);
  border-top:1px solid var(--border)}
.stage{flex:1;display:flex;flex-direction:column;align-items:center;gap:3px;
  padding:7px 4px;border:1px solid var(--border);border-radius:6px;margin:0 3px;
  background:var(--panel2);transition:all .3s;position:relative}
.stage .sn{font-size:8px;color:var(--dim);text-transform:uppercase;letter-spacing:.1em}
.stage .sv{font-size:11px;font-weight:700;color:var(--text)}
.stage.on{border-color:var(--accent);box-shadow:0 0 12px rgba(57,217,138,.35);
  background:rgba(57,217,138,.07)}
.stage.on .sn{color:var(--accent)}
.parr{display:flex;align-items:center;color:var(--dim);font-size:14px;padding:0 1px}

/* ── feeds ── */
.feed{flex:1;min-height:0;overflow-y:auto;padding:4px 0;scrollbar-width:thin}
.feed::-webkit-scrollbar{width:6px}
.feed::-webkit-scrollbar-thumb{background:#16202e;border-radius:3px}
.row{display:flex;align-items:baseline;gap:8px;padding:2.5px 12px;
  border-left:2px solid transparent;animation:slidein .25s ease}
.row:hover{background:rgba(255,255,255,.02)}
@keyframes slidein{from{opacity:0;transform:translateX(-6px)}to{opacity:1;transform:none}}
.row .t{color:var(--dim);font-size:9.5px;flex-shrink:0;width:50px}
.row .ag{font-weight:700;flex-shrink:0}
.row .ar{color:var(--dim);flex-shrink:0}
.row .ms{color:var(--text);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.row.msg{border-left-color:var(--cyan)}
.row.act{border-left-color:#1d3043}
.row.risk{border-left-color:var(--amber)}
.row.enter{border-left-color:var(--accent);background:rgba(57,217,138,.05)}
.row.exit{border-left-color:var(--blue)}
.row.halt{border-left-color:var(--red);background:rgba(248,81,73,.07)}
.tag{font-size:8px;padding:0 4px;border-radius:3px;font-weight:700;flex-shrink:0;
  text-transform:uppercase;letter-spacing:.05em}
.tag.msg{background:#0d2b30;color:var(--cyan)}
.tag.act{background:#11202e;color:var(--dim)}
.tag.plan{background:#0d2a1c;color:var(--accent)}
.tag.exit{background:#0d1d2e;color:var(--blue)}
.tag.mirror{background:#1d1430;color:var(--violet)}
.tag.risk{background:#2a2410;color:var(--amber)}

/* trades */
.book{display:grid;grid-template-columns:1fr 1fr;gap:0;border-top:1px solid var(--border)}
.book>div{padding:6px 10px}
.book .bk-hd{font-size:8.5px;color:var(--dim);text-transform:uppercase;letter-spacing:.1em;margin-bottom:3px}
.posrow{display:flex;justify-content:space-between;font-size:10.5px;padding:1px 0}
.posrow .mk{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--dim)}
.empty{color:#33414f;font-size:10px;padding:6px 12px;font-style:italic}
.flash{animation:fl .6s ease}
@keyframes fl{0%{background:rgba(57,217,138,.25)}100%{background:transparent}}

/* ── decision trace cards ── */
.trace{margin:5px 8px;border:1px solid var(--border);border-radius:7px;
  background:var(--panel2);overflow:hidden;animation:slidein .25s ease}
.trace.enter{border-left:3px solid var(--accent)}
.trace.skip{border-left:3px solid #2a3a48}
.trace.halt{border-left:3px solid var(--red);background:rgba(248,81,73,.07)}
.trace.mirror{border-left:3px solid var(--violet)}
.tr-hd{display:flex;align-items:center;gap:8px;padding:6px 9px}
.tr-badge{font-size:8px;font-weight:700;padding:1px 6px;border-radius:3px;
  text-transform:uppercase;letter-spacing:.04em;flex-shrink:0}
.tr-badge.enter{background:#0d2a1c;color:var(--accent)}
.tr-badge.skip{background:#1a2430;color:var(--dim)}
.tr-badge.win{background:#0d2a1c;color:var(--accent)}
.tr-badge.loss{background:#2a1010;color:var(--red)}
.tr-badge.halt{background:#2a1010;color:var(--red)}
.tr-mk{flex:1;font-size:11px;color:var(--text);overflow:hidden;
  text-overflow:ellipsis;white-space:nowrap}
.tr-conv{font-size:11px;font-weight:700;flex-shrink:0}
.tr-t{font-size:9px;color:var(--dim);flex-shrink:0}
.tr-reason{padding:0 9px 7px 9px;font-size:10px;color:var(--dim);line-height:1.45}
.tr-out{padding:5px 9px;border-top:1px dashed var(--border);font-size:10px;
  display:flex;gap:8px;align-items:center}
.cbar{height:4px;border-radius:2px;background:#1a2430;width:70px;overflow:hidden;flex-shrink:0}
.cbar>div{height:100%;background:var(--accent)}

/* ── agent inspector ── */
.insp{padding:11px 13px;font-size:11px;overflow-y:auto;flex:1;min-height:0}
.insp h4{font-size:14px;color:var(--cyan);margin-bottom:1px;text-transform:capitalize}
.insp .role-team{color:var(--dim);font-size:10px;margin-bottom:9px;text-transform:uppercase;letter-spacing:.06em}
.insp .job{color:var(--text);font-size:10.5px;line-height:1.5;margin-bottom:10px;
  padding:7px 9px;background:var(--panel2);border-radius:6px;border:1px solid var(--border)}
.insp .kv{display:flex;justify-content:space-between;padding:3px 0;border-bottom:1px solid #111a24}
.insp .kv span:first-child{color:var(--dim)}
.insp .sec{margin-top:10px;color:var(--dim);font-size:8.5px;text-transform:uppercase;letter-spacing:.1em}
.insp-hint{color:#33414f;font-style:italic;font-size:10px;padding:6px 2px}
.node.sel circle.body{stroke:var(--cyan)!important;stroke-width:2.5;
  filter:drop-shadow(0 0 8px var(--cyan))}
</style>
</head>
<body>

<div class="bar">
  <span class="live-dot"></span>
  <span class="brand">◢ POLYMARKET · MAS</span>
  <div class="sep"></div>
  <div class="stat"><span class="k">Agents</span><span class="v" id="s-agents">—</span></div>
  <div class="stat"><span class="k">Teams</span><span class="v" id="s-teams">—</span></div>
  <div class="sep"></div>
  <div class="stat"><span class="k">Scalp PnL</span><span class="v" id="s-spnl">—</span></div>
  <div class="stat"><span class="k">Scalp WR</span><span class="v" id="s-swr">—</span></div>
  <div class="stat"><span class="k">Open</span><span class="v" id="s-sopen">—</span></div>
  <div class="sep"></div>
  <div class="stat"><span class="k">Copy PnL</span><span class="v" id="s-cpnl">—</span></div>
  <div class="stat"><span class="k">Qualified W</span><span class="v" id="s-cq">—</span></div>
  <div class="sep"></div>
  <div class="stat"><span class="k">Risk</span><span class="v" id="s-risk">—</span></div>
  <div class="stat"><span class="k">Msg/s</span><span class="v" id="s-rate">0</span></div>
  <div style="flex:1"></div>
  <div class="stat" style="text-align:right"><span class="k">Stream</span><span class="v" id="s-conn">connecting…</span></div>
  <div class="stat" style="text-align:right"><span class="k">Clock UTC</span><span class="v" id="s-clk">—</span></div>
</div>

<div class="wrap">
  <!-- LEFT: graph + pipeline -->
  <div class="left">
    <div class="pane">
      <div class="pane-hd"><span><b>LIVE COMMS GRAPH</b> · agents message each other in real time</span>
        <span id="g-last" class="muted">—</span></div>
      <svg id="graph" viewBox="0 0 1000 720" preserveAspectRatio="xMidYMid meet"></svg>
    </div>
    <div class="pipe" id="pipe">
      <div class="stage" data-st="data"><span class="sn">① Market Data</span><span class="sv" id="p-data">—</span></div>
      <div class="parr">▸</div>
      <div class="stage" data-st="signal"><span class="sn">② Signal</span><span class="sv" id="p-signal">—</span></div>
      <div class="parr">▸</div>
      <div class="stage" data-st="risk"><span class="sn">③ Risk Gate</span><span class="sv" id="p-risk">—</span></div>
      <div class="parr">▸</div>
      <div class="stage" data-st="exec"><span class="sn">④ Execution</span><span class="sv" id="p-exec">—</span></div>
      <div class="parr">▸</div>
      <div class="stage" data-st="pos"><span class="sn">⑤ Position/Exit</span><span class="sv" id="p-pos">—</span></div>
    </div>
  </div>

  <!-- RIGHT: decision trace + agent inspector -->
  <div class="right">
    <div class="pane">
      <div class="pane-hd"><span><b>DECISION TRACE</b> · signal→risk→trade · noise filtered</span>
        <span class="muted" id="trace-n">0</span></div>
      <div class="feed" id="traces">
        <div class="insp-hint" style="padding:10px 12px">waiting for first decision… (signals fire only on esports/tweet momentum)</div>
      </div>
    </div>
    <div class="pane">
      <div class="pane-hd"><span><b>AGENT INSPECTOR</b></span>
        <span class="muted">click a node ▸</span></div>
      <div class="insp" id="insp">
        <div class="insp-hint">Click any agent node in the graph to inspect its job, cadence, health, and latest output.</div>
      </div>
    </div>
  </div>
</div>

<script>
const NODES = __NODES__;
const SVG = document.getElementById('graph');
const SVGNS = "http://www.w3.org/2000/svg";
const TEAM_COLOR = {command:'#a371f7',market:'#3fd0e0',scalp:'#39d98a',
  ops:'#e3b341',copy:'#a371f7',research:'#58a6ff'};

// ── build graph ──
const edgeEls = {};           // "a|b" -> line el
function edgeKey(a,b){return [a,b].sort().join('|');}
function ensureEdge(a,b){
  if(!NODES[a]||!NODES[b])return null;
  const k=edgeKey(a,b);
  if(edgeEls[k])return edgeEls[k];
  const ln=document.createElementNS(SVGNS,'line');
  ln.setAttribute('x1',NODES[a].x);ln.setAttribute('y1',NODES[a].y);
  ln.setAttribute('x2',NODES[b].x);ln.setAttribute('y2',NODES[b].y);
  ln.setAttribute('class','edge');
  SVG.insertBefore(ln,SVG.firstChild.nextSibling||null);
  edgeEls[k]=ln;return ln;
}
// known channels (drawn faint up front)
const CHANNELS=[['marketdata','orchestrator'],['scanner','orchestrator'],
  ['signal','orchestrator'],['orchestrator','risk'],['risk','orchestrator'],
  ['orchestrator','execution'],['execution','orchestrator'],
  ['execution','position'],['position','orchestrator'],
  ['copyscout','copytrader'],['copytrader','orchestrator'],
  ['health','orchestrator'],['strategy','orchestrator'],['scanner','marketdata']];

// group labels
[['MARKET',150,150],['SCALP',360,610],['OPS',700,110],['COPY',865,560],
 ['RESEARCH',180,610],['COMMAND',500,45]].forEach(([t,x,y])=>{
  const tx=document.createElementNS(SVGNS,'text');
  tx.setAttribute('x',x);tx.setAttribute('y',y);tx.setAttribute('class','glabel');
  tx.setAttribute('text-anchor','middle');tx.textContent=t;SVG.appendChild(tx);
});

CHANNELS.forEach(([a,b])=>ensureEdge(a,b));

const nodeEls={};
for(const [name,n] of Object.entries(NODES)){
  const g=document.createElementNS(SVGNS,'g');
  g.setAttribute('class','node t-'+n.team+(n.lead?' lead':''));
  g.setAttribute('transform',`translate(${n.x},${n.y})`);
  const ring=document.createElementNS(SVGNS,'circle');
  ring.setAttribute('class','ring');ring.setAttribute('r',26);
  const c=document.createElementNS(SVGNS,'circle');
  c.setAttribute('class','body');c.setAttribute('r',24);
  const nm=document.createElementNS(SVGNS,'text');
  nm.setAttribute('class','nm');nm.setAttribute('y',2);nm.textContent=name.slice(0,9);
  const tm=document.createElementNS(SVGNS,'text');
  tm.setAttribute('class','tm');tm.setAttribute('y',13);tm.textContent=n.team;
  g.appendChild(ring);g.appendChild(c);g.appendChild(nm);g.appendChild(tm);
  if(n.lead){
    const pip=document.createElementNS(SVGNS,'circle');
    pip.setAttribute('class','lead-pip');pip.setAttribute('r',3);
    pip.setAttribute('cx',17);pip.setAttribute('cy',-17);g.appendChild(pip);
  }
  g.style.cursor='pointer';
  g.addEventListener('click',()=>selectNode(name));
  SVG.appendChild(g);
  nodeEls[name]=g;
}

// ── animations ──
function fireNode(name,kind){
  const g=nodeEls[name];if(!g)return;
  const cls=kind==='risk'?'fire-risk':kind==='red'?'fire-red':'fire';
  g.classList.add(cls);
  const ring=g.querySelector('.ring');
  ring.style.transition='none';ring.setAttribute('r',24);ring.style.opacity='.9';
  requestAnimationFrame(()=>{ring.style.transition='r .6s ease,opacity .6s ease';
    ring.setAttribute('r',40);ring.style.opacity='0';});
  setTimeout(()=>g.classList.remove(cls),650);
}
function sendPacket(a,b,color){
  if(!NODES[a]||!NODES[b]){if(NODES[a])fireNode(a);return;}
  const e=ensureEdge(a,b);if(e){e.classList.add('hot');setTimeout(()=>e.classList.remove('hot'),500);}
  const p=document.createElementNS(SVGNS,'circle');
  p.setAttribute('class','pkt');p.setAttribute('r',4.5);
  if(color)p.style.fill=color,p.style.filter=`drop-shadow(0 0 6px ${color})`;
  SVG.appendChild(p);
  const A=NODES[a],B=NODES[b],dur=620,t0=performance.now();
  fireNode(a);
  (function step(t){
    let k=(t-t0)/dur;if(k>=1){p.remove();fireNode(b,b==='risk'?'risk':'');return;}
    const e=1-Math.pow(1-k,2);
    p.setAttribute('cx',A.x+(B.x-A.x)*e);p.setAttribute('cy',A.y+(B.y-A.y)*e);
    requestAnimationFrame(step);
  })(t0+0.01);
}
function broadcast(a,color){
  fireNode(a);
  ['orchestrator','risk','signal','execution'].forEach((b,i)=>{
    if(b!==a)setTimeout(()=>sendPacket(a,b,color),i*40);
  });
}

// ── pipeline lane ──
let pipeTimers={};
function pulseStage(st,val){
  const el=document.querySelector(`.stage[data-st="${st}"]`);if(!el)return;
  el.classList.add('on');
  if(val!=null){const v=document.getElementById('p-'+ (st==='exec'?'exec':st));if(v)v.textContent=val;}
  clearTimeout(pipeTimers[st]);
  pipeTimers[st]=setTimeout(()=>el.classList.remove('on'),2500);
}

// ── helpers ──
const tracesEl=document.getElementById('traces');
function esc(s){return(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
function hhmmss(ts){const d=new Date((ts||Date.now()/1000)*1000);
  return d.toUTCString().slice(17,25);}
function mkKey(s){return (s||'').toLowerCase().replace(/[^a-z0-9]/g,'').slice(0,18);}

// ── noise filter: what counts as a real DECISION vs heartbeat spam ──
// graph packets + decision trace ONLY fire on these. tick/scan fan-out and
// handle/cycle actions are the 90% noise we strip so the story is legible.
const DECISION_MT=new Set(['signal','risk_check','risk_approved','risk_rejected',
  'enter','order_posted','order_rejected','risk_halt','wallets_qualified']);
const NOISE_ACT=new Set(['handle','cycle_start','cycle_done']);
const MSG_COLOR={signal:'#3fd0e0',risk_check:'#e3b341',risk_approved:'#39d98a',
  risk_rejected:'#f85149',enter:'#39d98a',order_posted:'#39d98a',
  order_rejected:'#f85149',risk_halt:'#f85149',
  wallets_qualified:'#a371f7',mirror_state:'#a371f7',exit:'#58a6ff'};

// ── msg rate (counts ALL bus traffic — real throughput metric) ──
let rateWin=[];
function tickRate(){rateWin.push(Date.now());
  const cut=Date.now()-3000;rateWin=rateWin.filter(t=>t>cut);
  document.getElementById('s-rate').textContent=(rateWin.length/3).toFixed(1);}

// ── decision trace: thread plan → exit by market ──
let traceN=0; const traceMap={};   // marketKey -> trace card element
function bumpN(){document.getElementById('trace-n').textContent=++traceN;}
function clearHint(){const h=tracesEl.querySelector('.insp-hint');if(h)h.remove();}
function trimTraces(){while(tracesEl.children.length>60)tracesEl.removeChild(tracesEl.lastChild);}

function onPlan(ev){
  clearHint();
  const enter=ev.decision==='ENTER', key=mkKey(ev.market);
  const conv=ev.conviction!=null?+ev.conviction:null;
  const card=document.createElement('div');
  card.className='trace '+(enter?'enter':'skip');
  card.innerHTML=
    `<div class="tr-hd">`+
      `<span class="tr-badge ${enter?'enter':'skip'}">${esc(ev.decision||'?')}</span>`+
      `<span class="tr-mk">${esc(ev.market||'')}</span>`+
      (conv!=null?`<div class="cbar"><div style="width:${Math.round(conv*100)}%;background:${conv>=0.6?'var(--accent)':'var(--amber)'}"></div></div>`+
        `<span class="tr-conv" style="color:${conv>=0.6?'var(--accent)':'var(--amber)'}">${conv.toFixed(2)}</span>`:'')+
      `<span class="tr-t">${hhmmss(ev.ts)}</span>`+
    `</div>`+
    (ev.rationale?`<div class="tr-reason">${esc(ev.rationale)}</div>`:'');
  tracesEl.insertBefore(card,tracesEl.firstChild);
  if(enter&&key)traceMap[key]={el:card};
  trimTraces();bumpN();
  pulseStage('signal',enter?'▲':'·');
}

function onExit(ev){
  clearHint();
  const key=mkKey(ev.market),pnl=+ev.pnl||0,win=pnl>=0;
  const out=`<div class="tr-out">`+
    `<span class="tr-badge ${win?'win':'loss'}">EXIT</span>`+
    `<span style="color:${win?'var(--accent)':'var(--red)'};font-weight:700">${win?'+':''}${pnl.toFixed(3)}</span>`+
    `<span class="muted">${esc(ev.reason||'')}${ev.fill?' ['+esc(ev.fill)+']':''}</span></div>`;
  const m=traceMap[key];
  if(m&&m.el){m.el.insertAdjacentHTML('beforeend',out);m.el.classList.add('flash');delete traceMap[key];}
  else{
    const card=document.createElement('div');card.className='trace '+(win?'enter':'skip');
    card.innerHTML=`<div class="tr-hd"><span class="tr-badge ${win?'win':'loss'}">EXIT</span>`+
      `<span class="tr-mk">${esc(ev.market||'—')} ${esc(ev.direction||'')}</span>`+
      `<span class="tr-t">${hhmmss(ev.ts)}</span></div>`+out;
    tracesEl.insertBefore(card,tracesEl.firstChild);trimTraces();bumpN();
  }
  pulseStage('pos','◆');
}

function onMirror(ev){
  clearHint();const pnl=+ev.pnl||0,win=pnl>=0;
  const card=document.createElement('div');card.className='trace mirror';
  card.innerHTML=`<div class="tr-hd"><span class="tr-badge skip" style="color:var(--violet)">MIRROR</span>`+
    `<span class="tr-mk">${esc(ev.wallet||'')} · ${esc(ev.subtype||'')}</span>`+
    `<span class="tr-conv" style="color:${win?'var(--accent)':'var(--red)'}">${win?'+':''}${pnl.toFixed(3)}</span>`+
    `<span class="tr-t">${hhmmss(ev.ts)}</span></div>`+
    (ev.reason?`<div class="tr-reason">${esc(ev.reason)}</div>`:'');
  tracesEl.insertBefore(card,tracesEl.firstChild);trimTraces();bumpN();
}

function onHalt(ev){
  clearHint();
  const card=document.createElement('div');card.className='trace halt';
  card.innerHTML=`<div class="tr-hd"><span class="tr-badge halt">⛔ RISK HALT</span>`+
    `<span class="tr-mk">${esc(ev.summary||ev.reason||'limit breached')}</span>`+
    `<span class="tr-t">${hhmmss(ev.ts)}</span></div>`;
  tracesEl.insertBefore(card,tracesEl.firstChild);trimTraces();bumpN();
}

// ── event router ──
function onEvent(ev){
  const ty=ev.type;
  if(ty==='heartbeat')return;
  tickRate();
  if(ty==='agentmsg'){
    const f=ev.from_agent,t=ev.to_agent,mt=ev.msg_type;
    // GRAPH: only animate on real decisions — kill the tick/scan fan-out flood
    if(DECISION_MT.has(mt)){
      const color=MSG_COLOR[mt]||'#39d98a';
      if(t==='broadcast')broadcast(f,color); else sendPacket(f,t,color);
      document.getElementById('g-last').textContent=`${f} → ${t} · ${mt}`;
    }
    // PIPELINE lane: heartbeat-light on ticks (no packet), bright on decisions
    if(mt==='tick')pulseStage('data',ev.summary?ev.summary.split(' ')[0]:'·');
    if(mt==='signal')pulseStage('signal','▲');
    if(mt==='risk_check'||mt==='risk_approved')pulseStage('risk','✓');
    if(mt==='risk_rejected'||mt==='risk_halt')pulseStage('risk','✗');
    if(mt==='enter'||mt==='order_posted')pulseStage('exec','●');
    if(mt==='risk_halt')onHalt(ev);
  }
  else if(ty==='action'){
    // node glow ONLY on meaningful actions, not handle/cycle heartbeat
    if(!NOISE_ACT.has(ev.action))fireNode(ev.agent, ev.level==='warn'||ev.level==='error'?'red':'');
  }
  else if(ty==='plan')onPlan(ev);
  else if(ty==='exit')onExit(ev);
  else if(ty==='mirror')onMirror(ev);
}

// ── agent inspector ──
const AGENT_INFO={
  orchestrator:{job:'Routes signal→risk as an audit trail. No domain work — execution enforces the real gate locally.',cad:'5s'},
  marketdata:{job:'Logs live price ticks to the DB and broadcasts a tick to all agents.',cad:'20s'},
  scanner:{job:'Maintains the tradeable-market universe via gamma scan + cache.',cad:'60s'},
  signal:{job:'Computes k=2 momentum per esports/tweet market; emits a signal with direction + chain-flow when it fires.',cad:'20s'},
  risk:{job:'Single halt authority over BOTH books (scalp+copy). Publishes mas_risk snapshot the executors gate on.',cad:'10s'},
  execution:{job:'Opens new scalp entries (paper maker limit), gated on the shared risk halt. Does not manage exits.',cad:'20s'},
  position:{job:'Manages open positions: TP 5c / SL 3c / time-stop + resolves pending fills. Runs even when halted.',cad:'20s'},
  copyscout:{job:'Chain ingest + qualifies proven wallets into the copyable pool.',cad:'15s'},
  copytrader:{job:'Mirrors qualified wallets full round-trip (entry+exit), risk-gated.',cad:'20s'},
  strategy:{job:'Hourly LLM strategic review of aggregates. Advisory only — never auto-applied.',cad:'1h'},
  health:{job:'Monitors per-agent staleness + data freshness; publishes mas_health and team rollups.',cad:'30s'},
};
let REG={}, selNode=null;
function selectNode(name){
  selNode=name;
  Object.values(nodeEls).forEach(g=>g.classList.remove('sel'));
  if(nodeEls[name])nodeEls[name].classList.add('sel');
  renderInspector();
}
function renderInspector(){
  if(!selNode)return;
  const info=AGENT_INFO[selNode]||{}, r=REG[selNode]||{}, nd=NODES[selNode]||{};
  const now=Date.now()/1000, age=r.ts?Math.round(now-r.ts):null;
  const skip=new Set(['ts','status','cycle','team','lead']);
  const extra=Object.entries(r).filter(([k,v])=>!skip.has(k)&&typeof v!=='object');
  document.getElementById('insp').innerHTML=
    `<h4>${esc(selNode)}</h4>`+
    `<div class="role-team">${esc(nd.team||'')} team${nd.lead?' · lead':''} · cadence ${info.cad||'?'}</div>`+
    `<div class="job">${esc(info.job||'')}</div>`+
    `<div class="kv"><span>status</span><span class="${r.status==='ok'?'pos':(r.status?'warn':'muted')}">${esc(r.status||'—')}</span></div>`+
    `<div class="kv"><span>cycle</span><span>#${r.cycle||0}</span></div>`+
    `<div class="kv"><span>heartbeat</span><span class="${age!=null&&age<90?'pos':'warn'}">${age!=null?age+'s ago':'—'}</span></div>`+
    (extra.length?`<div class="sec">latest output</div>`+
      extra.map(([k,v])=>`<div class="kv"><span>${esc(k)}</span><span>${esc(String(v))}</span></div>`).join(''):
      `<div class="sec">latest output</div><div class="insp-hint">no structured output last cycle</div>`);
}

// ── SSE ──
let es;
function connectSSE(){
  es=new EventSource('/events');
  es.onopen=()=>{document.getElementById('s-conn').innerHTML='<span class="pos">● live</span>';};
  es.onmessage=(m)=>{try{onEvent(JSON.parse(m.data));}catch(e){}};
  es.onerror=()=>{document.getElementById('s-conn').innerHTML='<span class="warn">○ reconnect…</span>';
    es.close();setTimeout(connectSSE,2000);};
}
connectSSE();

// ── snapshot poll (health, positions, pnl, staleness) ──
async function poll(){
  try{
    const r=await fetch('/api/live',{cache:'no-store'});if(!r.ok)return;
    const d=await r.json();
    // top bar
    const reg=d.agent_registry||{},teams=d.mas_teams||{},risk=d.mas_risk||{};
    REG=reg; if(selNode)renderInspector();
    const now=Date.now()/1000;
    let nOk=0,nTot=0;
    for(const [nm,v] of Object.entries(reg)){
      if(!NODES[nm])continue;nTot++;
      const age=now-(v.ts||0);const stale=age>90;
      nodeEls[nm]&&nodeEls[nm].classList.toggle('stale',stale);
      if(!stale)nOk++;
    }
    document.getElementById('s-agents').innerHTML=
      `<span class="${nOk===nTot?'pos':'warn'}">${nOk}/${nTot}</span>`;
    let tOk=0,tTot=0;for(const v of Object.values(teams)){tTot++;if(v.healthy)tOk++;}
    document.getElementById('s-teams').innerHTML=
      `<span class="${tOk===tTot?'pos':'warn'}">${tOk}/${tTot}</span>`;
    const sc=d.scalp||{},cm=d.copymirror||{};
    setPnl('s-spnl',sc.total_pnl);setPnl('s-cpnl',cm.pnl);
    document.getElementById('s-swr').textContent=sc.wr!=null?(sc.wr*100).toFixed(0)+'%':'—';
    document.getElementById('s-sopen').textContent=(sc.n_open||0)+'+'+(sc.n_pending||0)+'p';
    document.getElementById('s-cq').textContent=cm.n_qualified||0;
    // risk
    const gh=risk.halted,th=risk.team_halted||{};
    let rtxt='<span class="pos">clear</span>';
    if(gh)rtxt='<span class="neg">GLOBAL HALT</span>';
    else if(th.scalp||th.copy)rtxt=`<span class="warn">${th.scalp?'scalp ':''}${th.copy?'copy':''} halt</span>`;
    document.getElementById('s-risk').innerHTML=rtxt;
  }catch(e){}
}
function setPnl(id,v){const el=document.getElementById(id);if(v==null){el.textContent='—';return;}
  el.textContent=(v>=0?'+':'')+(+v).toFixed(2);el.className='v '+(v>=0?'pos':'neg');}
poll();setInterval(poll,3000);

// clock
setInterval(()=>{document.getElementById('s-clk').textContent=
  new Date().toUTCString().slice(17,25);},1000);
</script>
</body>
</html>"""

_PAGE = _PAGE.replace("__NODES__", _NODES_JSON)
