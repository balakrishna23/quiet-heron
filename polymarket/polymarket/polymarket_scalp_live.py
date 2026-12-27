"""
polymarket_scalp_live.py — Live interactive scalp-trading dashboard.

Real-time view of HOW the scalp engine trades:
  - per-market price TRACE (UP-token mid over time, from scalp_prices.jsonl)
  - ENTRY / EXIT markers on the trace, TP / SL guide lines
  - live ORDER FEED (open + resolved scalps, entry/exit/PnL/exit-reason)
  - cumulative PnL curve
  - summary stats (WR, total PnL, mean PnL/trade, meta-model status)

Two entry points:
  live_data()   -> JSON payload (polled by the page every few seconds)
  render_page() -> self-contained HTML (Chart.js via CDN) that polls /api/scalp

Wired into agents/dashboard_v3.py as routes /scalp (HTML) + /api/scalp (JSON).

CLI (prints JSON payload):
    python3 -m agents.polymarket.polymarket_scalp_live
"""

from __future__ import annotations

import json
import time
from collections import defaultdict
from pathlib import Path

DATA = Path(__file__).parent / "data"
META = DATA / "scalp_meta_model.pkl"
try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

ACTIVE_WINDOW_S = 1800     # market considered "live" if a tick in last 30 min
MAX_PTS = 300             # cap series points per market (payload size)


def _to_up(price: float, direction: str) -> float:
    """Convert a side-token price to UP-token space for plotting on the trace."""
    return price if direction == "UP" else (1.0 - price)


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    for ln in path.read_text().splitlines():
        if not ln.strip():
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            continue
    return out


def _market_series(now: float) -> dict:
    """Group recent logger ticks → {cid: {meta + series}}."""
    rows = db.price_rows(since_ts=now - 2 * ACTIVE_WINDOW_S)
    by = defaultdict(list)
    meta = {}
    for r in rows:
        cid = r.get("condition_id") or r.get("cid")
        mid = r.get("up_mid")
        ts = r.get("ts")
        if not cid or mid is None or ts is None:
            continue
        by[cid].append([float(ts), float(mid)])
        meta[cid] = {  # last-seen metadata wins
            "asset": r.get("asset", ""), "tf": r.get("tf", ""),
            "end_ts": r.get("end_ts"), "start_ts": r.get("start_ts"),
            "secs_left": r.get("secs_left"),
            "bid": r.get("bid"), "ask": r.get("ask"),
        }
    out = {}
    for cid, pts in by.items():
        pts.sort(key=lambda x: x[0])
        last_ts = pts[-1][0]
        out[cid] = {**meta[cid], "series": pts[-MAX_PTS:],
                    "last_ts": last_ts,
                    "active": (now - last_ts) <= ACTIVE_WINDOW_S}
    return out


def live_data() -> dict:
    now = time.time()
    markets = _market_series(now)

    opens = db.get_state("open", []) or []
    resolved = db.trades()

    # attach positions to their market (for trace overlays), in UP-space
    pos_by_cid = defaultdict(lambda: {"open": [], "resolved": []})
    for p in opens:
        cid = p.get("cid")
        d = p.get("direction", "UP")
        pos_by_cid[cid]["open"].append({
            "open_ts": p.get("open_ts"), "direction": d,
            "entry_up": _to_up(float(p.get("entry", 0)), d),
            "target_up": _to_up(float(p.get("target", 0)), d),
            "stop_up": _to_up(float(p.get("stop", 0)), d),
            "pwin": p.get("meta_pwin"), "strat": p.get("strat", ""),
        })
    for r in resolved:
        cid = r.get("cid")
        d = r.get("direction", "UP")
        pos_by_cid[cid]["resolved"].append({
            "open_ts": r.get("open_ts"), "exit_ts": r.get("exit_ts"),
            "direction": d,
            "entry_up": _to_up(float(r.get("entry", 0)), d),
            "exit_up": _to_up(float(r.get("exit_px", r.get("exit", 0)) or 0), d),
            "pnl": r.get("pnl"), "exit_reason": r.get("exit_reason", ""),
            "pwin": r.get("meta_pwin"),
        })

    # build market list (active first, then by recency)
    mkts = []
    for cid, m in markets.items():
        mkts.append({
            "cid": cid, "asset": m["asset"], "tf": m["tf"],
            "secs_left": m.get("secs_left"), "active": m["active"],
            "last_ts": m["last_ts"], "series": m["series"],
            "positions": pos_by_cid.get(cid, {"open": [], "resolved": []}),
        })
    mkts.sort(key=lambda x: (not x["active"], -x["last_ts"]))

    # cumulative PnL curve from resolved (by exit_ts), $ terms
    rs = sorted([r for r in resolved if r.get("exit_ts")],
                key=lambda r: r["exit_ts"])
    cum = 0.0
    pnl_curve = []
    for r in rs:
        cum += (r.get("pnl") or 0)            # pnl already in $ (per-share × shares)
        pnl_curve.append([r["exit_ts"], round(cum, 4)])

    # order feed (newest first): open then resolved interleaved by time
    feed = []
    for p in opens:
        feed.append({
            "ts": p.get("open_ts"), "kind": "OPEN",
            "asset": p.get("asset"), "tf": p.get("tf"),
            "direction": p.get("direction"),
            "px": p.get("entry"), "pnl": None,
            "pwin": p.get("meta_pwin"), "strat": p.get("strat", ""),
            "reason": "entry",
        })
    for r in resolved:
        feed.append({
            "ts": r.get("exit_ts") or r.get("open_ts"), "kind": "EXIT",
            "asset": r.get("asset"), "tf": r.get("tf"),
            "direction": r.get("direction"),
            "px": r.get("exit_px", r.get("exit")), "pnl": r.get("pnl"),
            "pwin": r.get("meta_pwin"), "strat": r.get("strat", ""),
            "reason": r.get("exit_reason", ""),
        })
    feed.sort(key=lambda x: (x["ts"] or 0), reverse=True)
    feed = feed[:40]

    # summary
    n = len(resolved)
    wins = sum(1 for r in resolved if (r.get("pnl") or 0) > 0)
    tot_pnl = sum((r.get("pnl") or 0) for r in resolved)   # pnl already in $
    mean_c = (100 * sum((r.get("pnl") or 0) for r in resolved) / n) if n else None

    # pro risk + health (24/7 monitoring)
    day_start = now - (now % 86400)
    today_pnl = sum((r.get("pnl") or 0)
                    for r in resolved if (r.get("exit_ts") or 0) >= day_start)
    health = db.get_state("health", {}) or {}

    # brain: recent trade plans (decision + conviction + rationale)
    plans = []
    try:
        recs = db.plans(25)
        plans = [{"ts": r.get("ts"), "asset": r.get("asset"),
                  "decision": r.get("decision"), "conviction": r.get("conviction"),
                  "rationale": r.get("rationale")} for r in recs][::-1]
    except Exception:
        pass

    # LLM strategist review (advisory, hourly)
    strategy = None
    try:
        sr = db.get_state("strategy_review")
        if sr:
            rv = sr.get("review") or {}
            strategy = {"ts": sr.get("ts"), "status": sr.get("status"),
                        "diagnosis": rv.get("diagnosis"),
                        "fix": rv.get("fix"), "keep": rv.get("keep"),
                        "suggestions": rv.get("param_suggestions"),
                        "caution": rv.get("caution")}
    except Exception:
        pass

    return {
        "now": now,
        "plans": plans,
        "strategy": strategy,
        "summary": {
            "open": len(opens), "resolved": n,
            "wr": round(wins / n, 4) if n else None,
            "total_pnl_usd": round(tot_pnl, 2),
            "today_pnl_usd": round(today_pnl, 2),
            "equity_usd": round(500.0 + tot_pnl, 2),
            "mean_pnl_cents": round(mean_c, 2) if mean_c is not None else None,
            "active_markets": sum(1 for m in mkts if m["active"]),
            "meta_loaded": META.exists(),
            "healthy": health.get("healthy"),
            "last_tick_age": health.get("last_tick_age"),
            "pm_reachable": health.get("pm_reachable"),
        },
        "markets": mkts[:30],
        "pnl_curve": pnl_curve,
        "feed": feed,
    }


# ─────────────────────────────────────────────────────────────────────────────
# HTML page
# ─────────────────────────────────────────────────────────────────────────────
def render_page() -> str:
    return _PAGE


_PAGE = r"""<!DOCTYPE html>
<html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Scalp Live</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
  :root{--bg:#0b0e14;--panel:#141925;--line:#1f2733;--dim:#7d8aa0;--fg:#e6edf3;
        --pos:#2ec27e;--neg:#e5534b;--accent:#4c8dff;--warn:#d9a441;}
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--fg);font:13px/1.4 -apple-system,Segoe UI,Roboto,sans-serif}
  h1{font-size:18px;margin:0}
  .top{display:flex;align-items:center;gap:14px;padding:12px 16px;border-bottom:1px solid var(--line);position:sticky;top:0;background:var(--bg);z-index:5}
  .dot{width:8px;height:8px;border-radius:50%;background:var(--pos);display:inline-block;animation:pulse 1.6s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}
  .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;padding:14px 16px}
  .card{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:10px 12px}
  .card .l{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.04em}
  .card .v{font-size:20px;font-weight:600;margin-top:2px;font-variant-numeric:tabular-nums}
  .v.pos{color:var(--pos)}.v.neg{color:var(--neg)}
  .wrap{display:grid;grid-template-columns:2fr 1fr;gap:14px;padding:0 16px 24px}
  @media(max-width:900px){.wrap{grid-template-columns:1fr}}
  .sec{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px;margin-bottom:14px}
  .sec h2{font-size:13px;margin:0 0 10px;color:var(--dim);text-transform:uppercase;letter-spacing:.05em}
  .charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:12px}
  .chartbox{background:#0e131c;border:1px solid var(--line);border-radius:8px;padding:8px}
  .chartbox .hd{display:flex;justify-content:space-between;font-size:12px;margin-bottom:4px}
  .badge{font-size:10px;padding:1px 6px;border-radius:6px;background:#1c2433;color:var(--dim)}
  .badge.live{background:rgba(46,194,126,.15);color:var(--pos)}
  canvas{width:100%!important}
  table{width:100%;border-collapse:collapse;font-size:12px}
  th,td{text-align:left;padding:5px 6px;border-bottom:1px solid var(--line);white-space:nowrap}
  th{color:var(--dim);font-weight:500;font-size:11px}
  td.num{font-variant-numeric:tabular-nums;text-align:right}
  .tag{font-size:10px;padding:1px 6px;border-radius:5px}
  .tag.OPEN{background:rgba(76,141,255,.15);color:var(--accent)}
  .tag.EXIT{background:#1c2433;color:var(--dim)}
  .pnlpos{color:var(--pos)}.pnlneg{color:var(--neg)}
  .empty{color:var(--dim);padding:14px;text-align:center}
  .err{color:var(--warn);padding:8px 16px;font-size:12px}
</style></head><body>
<div class="top">
  <span class="dot" id="dot"></span>
  <h1>⚡ Scalp Live</h1>
  <span class="badge" id="clock">—</span>
  <span class="badge" id="metab">meta —</span>
  <span style="flex:1"></span>
  <span class="badge">MR + meta-label · band 8¢ · TP/SL 5¢</span>
</div>
<div id="err"></div>
<div class="cards" id="cards"></div>
<div class="wrap">
  <div>
    <div class="sec"><h2>Live Market Traces — entry ▲ / exit ● / TP·SL guides</h2>
      <div class="charts" id="charts"></div>
      <div class="empty" id="noch" style="display:none">No active markets logged yet</div>
    </div>
  </div>
  <div>
    <div class="sec"><h2>Cumulative PnL ($)</h2><div class="chartbox"><canvas id="pnlc" height="160"></canvas></div></div>
    <div class="sec"><h2>🤖 Strategist (qwen3, hourly · advisory)</h2><div id="strat" style="font-size:12px;line-height:1.5"></div></div>
    <div class="sec"><h2>🧠 Brain — Trade Decisions</h2>
      <table id="plans"><thead><tr><th>Time</th><th>Decision</th><th class="num">Conv</th><th>Rationale</th></tr></thead><tbody></tbody></table>
    </div>
    <div class="sec"><h2>Order Feed</h2>
      <table id="feed"><thead><tr><th>Time</th><th>Type</th><th>Mkt</th><th>Dir</th><th class="num">Px</th><th class="num">P(win)</th><th class="num">PnL</th><th>Reason</th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>
<script>
const charts={}; let pnlChart=null;
const fmtT=ts=>{if(!ts)return'—';const d=new Date(ts*1000);return d.toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',second:'2-digit'});};
const cents=v=>v==null?'—':(v>=0?'+':'')+(v*100).toFixed(1)+'¢';
function pointDS(label,pts,color,radius,style){return{label,data:pts,showLine:false,pointRadius:radius,pointStyle:style||'circle',borderColor:color,backgroundColor:color,parsing:false};}
function hline(label,y,x0,x1,color){return{label,data:[{x:x0,y},{x:x1,y}],showLine:true,pointRadius:0,borderColor:color,borderWidth:1,borderDash:[4,3],parsing:false};}
function drawMarket(m){
  const id='c_'+m.cid.slice(-10);
  let box=document.getElementById('box_'+id);
  if(!box){
    box=document.createElement('div');box.className='chartbox';box.id='box_'+id;
    box.innerHTML=`<div class="hd"><b>${m.asset}/${m.tf}</b><span class="badge ${m.active?'live':''}" id="b_${id}"></span></div><canvas id="${id}" height="150"></canvas>`;
    document.getElementById('charts').appendChild(box);
  }
  document.getElementById('b_'+id).textContent=m.active?('live '+(m.secs_left!=null?m.secs_left+'s':'')):'stale';
  document.getElementById('b_'+id).className='badge '+(m.active?'live':'');
  const series=m.series.map(p=>({x:p[0]*1000,y:p[1]}));
  const x0=series.length?series[0].x:0, x1=series.length?series[series.length-1].x:1;
  const ds=[{label:'UP mid',data:series,showLine:true,pointRadius:0,borderColor:'#4c8dff',borderWidth:1.5,tension:.25,parsing:false,fill:false}];
  const op=m.positions.open||[], rv=m.positions.resolved||[];
  const ent=[...op,...rv].filter(p=>p.open_ts).map(p=>({x:p.open_ts*1000,y:p.entry_up}));
  if(ent.length)ds.push(pointDS('entry',ent,'#d9a441',6,'triangle'));
  const ex=rv.filter(p=>p.exit_ts).map(p=>({x:p.exit_ts*1000,y:p.exit_up,_pnl:p.pnl}));
  if(ex.length)ds.push({label:'exit',data:ex,showLine:false,pointRadius:6,pointStyle:'circle',parsing:false,
     borderColor:ex.map(e=>e._pnl>=0?'#2ec27e':'#e5534b'),backgroundColor:ex.map(e=>e._pnl>=0?'#2ec27e':'#e5534b')});
  [...op].forEach(p=>{ds.push(hline('tp',p.target_up,x0,x1,'rgba(46,194,126,.5)'));ds.push(hline('sl',p.stop_up,x0,x1,'rgba(229,83,75,.5)'));});
  if(charts[id]){charts[id].data.datasets=ds;charts[id].options.scales.x.min=x0;charts[id].options.scales.x.max=x1;charts[id].update('none');}
  else{charts[id]=new Chart(document.getElementById(id),{type:'scatter',data:{datasets:ds},
    options:{animation:false,maintainAspectRatio:false,plugins:{legend:{display:false},
      tooltip:{callbacks:{label:c=>c.dataset.label+': '+(c.raw.y*100).toFixed(1)+'¢'}}},
      scales:{x:{type:'linear',min:x0,max:x1,ticks:{color:'#7d8aa0',maxTicksLimit:5,callback:v=>fmtT(v/1000)},grid:{color:'#1f2733'}},
              y:{ticks:{color:'#7d8aa0',callback:v=>(v*100).toFixed(0)+'¢'},grid:{color:'#1f2733'},suggestedMin:0,suggestedMax:1}}}});}
}
function drawPnl(curve){
  const pts=curve.map(p=>({x:p[0]*1000,y:p[1]}));
  if(pnlChart){pnlChart.data.datasets[0].data=pts;pnlChart.update('none');return;}
  pnlChart=new Chart(document.getElementById('pnlc'),{type:'line',data:{datasets:[{data:pts,borderColor:'#2ec27e',borderWidth:1.5,pointRadius:0,fill:true,backgroundColor:'rgba(46,194,126,.08)',tension:.2,parsing:false}]},
    options:{animation:false,maintainAspectRatio:false,plugins:{legend:{display:false}},
      scales:{x:{type:'linear',ticks:{color:'#7d8aa0',maxTicksLimit:5,callback:v=>fmtT(v/1000)},grid:{color:'#1f2733'}},
              y:{ticks:{color:'#7d8aa0',callback:v=>'$'+v.toFixed(2)},grid:{color:'#1f2733'}}}}});
}
function card(l,v,cls){return `<div class="card"><div class="l">${l}</div><div class="v ${cls||''}">${v}</div></div>`;}
async function tick(){
  try{
    const r=await fetch('/api/scalp',{cache:'no-store'});const d=await r.json();
    document.getElementById('err').innerHTML='';
    const s=d.summary;
    document.getElementById('clock').textContent=fmtT(d.now);
    document.getElementById('metab').textContent='meta '+(s.meta_loaded?'ON':'off');
    const wr=s.wr==null?'—':(s.wr*100).toFixed(1)+'%';
    const health=s.healthy===false?'<span style="color:var(--neg)">● DOWN</span>':(s.healthy?'<span style="color:var(--pos)">● LIVE</span>':'—');
    const age=s.last_tick_age==null?'':' '+s.last_tick_age+'s';
    document.getElementById('cards').innerHTML=
      card('Health',health+age)+
      card('Equity','$'+(s.equity_usd||0).toFixed(2),(s.total_pnl_usd||0)>=0?'pos':'neg')+
      card('Today PnL','$'+(s.today_pnl_usd||0).toFixed(2),(s.today_pnl_usd||0)>=0?'pos':'neg')+
      card('Total PnL','$'+s.total_pnl_usd.toFixed(2),s.total_pnl_usd>=0?'pos':'neg')+
      card('Active Markets',s.active_markets)+card('Open',s.open)+
      card('Resolved',s.resolved)+card('Win Rate',wr)+
      card('Mean/Trade',s.mean_pnl_cents==null?'—':cents(s.mean_pnl_cents/100),(s.mean_pnl_cents||0)>=0?'pos':'neg');
    const act=d.markets;
    document.getElementById('noch').style.display=act.length?'none':'block';
    const seen=new Set();
    act.forEach(m=>{seen.add('box_c_'+m.cid.slice(-10));drawMarket(m);});
    [...document.querySelectorAll('.charts .chartbox')].forEach(b=>{if(!seen.has(b.id)){b.remove();const id=b.id.slice(4);if(charts[id]){charts[id].destroy();delete charts[id];}}});
    drawPnl(d.pnl_curve);
    const se=document.getElementById('strat');
    if(se){const s=d.strategy;
      if(!s||s.status!=='ok'){se.innerHTML='<span class="empty">'+((s&&s.status)||'no review yet')+'</span>';}
      else{const li=a=>(a||[]).map(x=>'<li>'+(typeof x==='string'?x:JSON.stringify(x)).replace(/</g,'&lt;')+'</li>').join('');
        se.innerHTML=`<div style="color:var(--fg)"><b>Diagnosis:</b> ${(s.diagnosis||'').replace(/</g,'&lt;')}</div>`+
          (s.fix&&s.fix.length?`<div style="margin-top:6px;color:var(--neg)"><b>Fix:</b><ul style="margin:2px 0">${li(s.fix)}</ul></div>`:'')+
          (s.suggestions&&s.suggestions.length?`<div style="color:var(--warn)"><b>Suggestions (advisory):</b><ul style="margin:2px 0">${li(s.suggestions)}</ul></div>`:'')+
          (s.caution?`<div style="margin-top:4px;color:var(--dim)"><b>Caution:</b> ${(s.caution).replace(/</g,'&lt;')}</div>`:'');}}
    const pb=document.querySelector('#plans tbody');
    if(pb){pb.innerHTML=(d.plans&&d.plans.length)?d.plans.map(p=>{
      const dc=p.decision==='ENTER'?'pos':'dim';
      const cv=p.conviction==null?'—':p.conviction.toFixed(2);
      return `<tr><td>${fmtT(p.ts)}</td><td><span class="tag ${dc==='pos'?'OPEN':'EXIT'}">${p.decision}</span></td><td class="num">${cv}</td><td style="white-space:normal;font-size:11px">${(p.rationale||'').replace(/</g,'&lt;')}</td></tr>`;
    }).join(''):'<tr><td colspan="4" class="empty">No decisions yet — waiting for a momentum signal</td></tr>';}
    const tb=document.querySelector('#feed tbody');
    tb.innerHTML=d.feed.length?d.feed.map(f=>{
      const pnl=f.pnl==null?'':`<span class="${f.pnl>=0?'pnlpos':'pnlneg'}">${cents(f.pnl)}</span>`;
      const pw=f.pwin==null?'—':f.pwin.toFixed(2);
      const px=f.px==null?'—':(f.px*100).toFixed(1)+'¢';
      return `<tr><td>${fmtT(f.ts)}</td><td><span class="tag ${f.kind}">${f.kind}</span></td><td>${f.asset||''}/${f.tf||''}</td><td>${f.direction||''}</td><td class="num">${px}</td><td class="num">${pw}</td><td class="num">${pnl}</td><td>${f.reason||''}</td></tr>`;
    }).join(''):'<tr><td colspan="8" class="empty">No orders yet — waiting for an 8¢ deviation</td></tr>';
  }catch(e){document.getElementById('err').innerHTML='<div class="err">poll error: '+e+'</div>';}
}
tick();setInterval(tick,3000);
</script></body></html>"""


def main():
    print(json.dumps(live_data(), indent=2, default=str))


if __name__ == "__main__":
    main()
