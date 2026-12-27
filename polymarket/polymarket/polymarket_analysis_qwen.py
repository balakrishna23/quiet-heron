"""
analysis_qwen.py — Feed analysis snapshot to local Qwen via Ollama.
Outputs ranked action items to improve win rate.

Requires Ollama running locally:
    ollama serve
    ollama pull qwen2.5:7b   # or qwen2.5:14b, qwen2.5:32b

CLI:
    python3 -m agents.polymarket.polymarket_analysis_qwen
    python3 -m agents.polymarket.polymarket_analysis_qwen --model qwen2.5:14b
    python3 -m agents.polymarket.polymarket_analysis_qwen --snapshot /tmp/analysis.json
    python3 -m agents.polymarket.polymarket_analysis_qwen --export-first --days 30
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import urllib.request
import urllib.error
from pathlib import Path

try:
    from .polymarket_analysis_export import export, DEFAULT_OUT
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_analysis_export import export, DEFAULT_OUT

log = logging.getLogger("analysis_qwen")

OLLAMA_URL = "http://localhost:11434/api/generate"
DEFAULT_MODEL = "qwen2.5:7b"


# ─────────────────────────────────────────────────────────────────────────────
# Prompt builder
# ─────────────────────────────────────────────────────────────────────────────
def _build_prompt(snap: dict) -> str:
    wr = snap.get("win_rate_breakdown", {})
    loss = snap.get("loss_patterns", {})
    gates = snap.get("gate_stats", {})
    cov = snap.get("data_coverage", {})
    importances = snap.get("feature_importances", {})
    pnl = snap.get("recent_pnl", {})

    # Condense feature importances — only top 10 per model
    fi_summary = {}
    for model_name, fi_dict in importances.items():
        if model_name == "_meta":
            fi_summary["_meta"] = fi_dict
            continue
        if isinstance(fi_dict, dict):
            top = sorted(fi_dict.items(), key=lambda x: -x[1])[:10]
            fi_summary[model_name] = {k: v for k, v in top}

    prompt = f"""You are an expert quantitative trading analyst. I run a Polymarket binary options bot trading BTC/ETH/SOL Up/Down markets on 15-minute and 1-hour timeframes.

The bot uses XGBoost regime-specialist models (flat/chop/mid/trend regimes) with 28 features:
- Technical: rsi_div, macd_div, vwap_fade, bb_revert, obv_div, cvd_div
- Microstructure: ofi (order flow imbalance), realized_vol (Parkinson), liq_cluster
- Relative: rel_strength_btc, htf_align, htf_rsi, htf_macd, htf_bb_pos
- Funding: funding_extreme, funding_momentum, oi_delta
- Book: book_imbalance, book_depth_ratio, book_wall, poly_book_imbalance
- Poly: poly_velocity, poly_implied_p, poly_spread_pct
- Meta: time_elapsed_pct, news_blackout (currently always 0), smart_money (always None)

Current performance snapshot:

## Win Rate Breakdown
{json.dumps(wr, indent=2)}

## Feature Importances (top 10 per model)
{json.dumps(fi_summary, indent=2)}

## Loss Patterns (features most different between wins and losses)
{json.dumps(loss, indent=2)}

## Gate Statistics (what blocks trades most)
{json.dumps(gates, indent=2)}

## Data Coverage
{json.dumps(cov, indent=2)}

## Recent PnL (last {pnl.get("n", 0)} trades)
Overall WR: {pnl.get("overall_wr")} | Total PnL: {pnl.get("total_pnl")}
Last 20: {json.dumps(pnl.get("curve", []), indent=2)}

---

Analyze this data carefully and provide EXACTLY 5 ranked action items to improve win rate.

For each action item:
1. State the specific problem you identified in the data
2. State the exact implementation (code change, new gate, new feature, data collection target)
3. Estimate expected WR improvement (be conservative and realistic)
4. State the effort level: LOW / MEDIUM / HIGH

Focus on:
- Features with near-zero importance that waste compute
- Segments with WR < 50% that should be gated out
- Missing signals with clear evidence in the loss patterns
- Regime data imbalances causing specialist model failures
- Gate tuning opportunities (over-blocking or under-blocking)

Be specific and actionable. No generic advice. Reference actual numbers from the data.

Format each item as:
ACTION [N]: [title]
PROBLEM: [what the data shows]
IMPLEMENTATION: [exact change]
EXPECTED WR GAIN: [X%]
EFFORT: [LOW/MEDIUM/HIGH]
"""
    return prompt


# ─────────────────────────────────────────────────────────────────────────────
# Ollama call
# ─────────────────────────────────────────────────────────────────────────────
def _call_ollama(prompt: str, model: str = DEFAULT_MODEL,
                 timeout: int = 300) -> str:
    """Call local Ollama API. Returns generated text or raises."""
    payload = {
        "model": model,
        "prompt": prompt,
        "stream": False,
        "think": False,   # disable Qwen3 thinking mode for speed
        "options": {
            "temperature": 0.2,    # low temp = consistent, analytical output
            "top_p": 0.9,
            "num_predict": 2000,   # enough for 5 detailed action items
        }
    }
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        OLLAMA_URL,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            result = json.loads(resp.read().decode("utf-8"))
            return result.get("response", "").strip()
    except urllib.error.URLError as e:
        raise RuntimeError(
            f"Ollama not reachable at {OLLAMA_URL}. "
            f"Run: ollama serve && ollama pull {model}\nError: {e}"
        )


def _check_ollama_models(model: str) -> list[str]:
    """List available Ollama models. Returns [] if Ollama not running."""
    try:
        req = urllib.request.Request("http://localhost:11434/api/tags", method="GET")
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return [m["name"] for m in data.get("models", [])]
    except Exception:
        return []


# ─────────────────────────────────────────────────────────────────────────────
# Claude (Anthropic API) provider
# ─────────────────────────────────────────────────────────────────────────────
DEFAULT_CLAUDE_MODEL = "claude-sonnet-4-5"


def _load_env_file(path: str = "~/.config/paisal/agents.env") -> None:
    """Load KEY=VALUE pairs from env file into os.environ if not already set."""
    import os
    p = Path(os.path.expanduser(path))
    if not p.exists():
        return
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        k = k.strip(); v = v.strip().strip('"').strip("'")
        if k and not os.environ.get(k):
            os.environ[k] = v


def _call_claude(prompt: str, model: str = DEFAULT_CLAUDE_MODEL,
                  max_tokens: int = 2500, timeout: int = 120) -> str:
    """Call Anthropic API. Requires ANTHROPIC_API_KEY env var.
    Returns generated text or raises RuntimeError."""
    try:
        import anthropic
    except ImportError:
        raise RuntimeError("anthropic SDK not installed. pip install anthropic")

    import os
    if not os.environ.get("ANTHROPIC_API_KEY"):
        _load_env_file()  # try sourcing paisal env file
    if not os.environ.get("ANTHROPIC_API_KEY"):
        raise RuntimeError("ANTHROPIC_API_KEY not set in env or ~/.config/paisal/agents.env")

    client = anthropic.Anthropic(timeout=float(timeout))
    try:
        msg = client.messages.create(
            model=model,
            max_tokens=max_tokens,
            temperature=0.2,
            messages=[{"role": "user", "content": prompt}],
        )
        # Concatenate all text blocks
        parts = [b.text for b in msg.content if hasattr(b, "text")]
        return "".join(parts).strip()
    except Exception as e:
        raise RuntimeError(f"Claude API call failed: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────
def analyze(snapshot_path: Path | None = None,
            model: str = DEFAULT_MODEL,
            export_first: bool = False,
            days: int | None = None,
            provider: str = "qwen") -> str:
    """Run analysis. Returns LLM's response string.
    provider: 'qwen' (Ollama, local) or 'claude' (Anthropic API)."""

    if export_first:
        log.info("running analysis export first...")
        export(days=days)

    snap_path = snapshot_path or DEFAULT_OUT
    if not snap_path.exists():
        raise FileNotFoundError(
            f"No snapshot at {snap_path}. Run with --export-first or "
            "run analysis_export.py first."
        )

    log.info("loading snapshot from %s", snap_path)
    with open(snap_path) as f:
        snap = json.load(f)

    prompt = _build_prompt(snap)
    log.info("prompt built (%d chars). Provider=%s model=%s",
             len(prompt), provider, model)

    if provider == "claude":
        # If user passed default qwen model, switch to default claude model
        if model.startswith("qwen"):
            model = DEFAULT_CLAUDE_MODEL
        response = _call_claude(prompt, model=model)
    else:
        # Check Ollama
        available = _check_ollama_models(model)
        if not available:
            raise RuntimeError("Ollama not running. Start with: ollama serve")
        log.info("Ollama available. Models: %s", available)
        if model not in available:
            log.warning("model %s not found. Available: %s", model, available)
            if available:
                model = available[0]
                log.info("falling back to: %s", model)
            else:
                raise RuntimeError(f"No models available. Run: ollama pull {DEFAULT_MODEL}")
        response = _call_ollama(prompt, model=model)

    # Save response alongside snapshot
    out_path = snap_path.parent / "analysis_recommendations.txt"
    with open(out_path, "w") as f:
        f.write(f"Provider: {provider}\n")
        f.write(f"Model: {model}\n")
        f.write(f"Snapshot: {snap_path}\n")
        f.write("=" * 60 + "\n\n")
        f.write(response)
    log.info("recommendations written → %s", out_path)
    return response


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--provider", choices=("qwen", "claude"), default="qwen",
                    help="LLM provider: 'qwen' (local Ollama) or 'claude' (Anthropic API)")
    ap.add_argument("--model", default=DEFAULT_MODEL,
                    help=f"Model name. Default qwen3:8b for qwen, claude-sonnet-4-5 for claude")
    ap.add_argument("--snapshot", type=str, default=None,
                    help="Path to analysis snapshot JSON")
    ap.add_argument("--export-first", action="store_true",
                    help="Run analysis_export first, then analyze")
    ap.add_argument("--days", type=int, default=None,
                    help="Days window for export (used with --export-first)")
    args = ap.parse_args()

    try:
        response = analyze(
            snapshot_path=Path(args.snapshot) if args.snapshot else None,
            model=args.model,
            export_first=args.export_first,
            days=args.days,
            provider=args.provider,
        )
        print("\n" + "=" * 60)
        print("QWEN ANALYSIS RECOMMENDATIONS")
        print("=" * 60 + "\n")
        print(response)
    except RuntimeError as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
